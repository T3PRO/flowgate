-- Checks all rules of one request together: either every rule counts it, or none does.
-- KEYS: one for each rule. ARGV: time in microseconds or '', cost, then for each rule
-- algorithm, limit, period in microseconds, burst.
local now
if ARGV[1] == '' then
    -- The clock of Redis. The clocks of the web servers do not have to agree.
    local clock = redis.call('TIME')
    now = clock[1] * 1000000 + clock[2]
else
    now = tonumber(ARGV[1])
end
local cost = tonumber(ARGV[2])
local answer, new = {}, {}
local allowed = true

for i, key in ipairs(KEYS) do
    local base = 2 + (i - 1) * 4
    local algorithm, limit = ARGV[base + 1], tonumber(ARGV[base + 2])
    local period, burst = tonumber(ARGV[base + 3]), tonumber(ARGV[base + 4])
    local state, left, wait, life
    if algorithm == 'bucket' then
        local gap = period / limit
        local full_at = math.max(tonumber(redis.call('GET', key) or 0), now) + cost * gap
        wait = full_at - burst * gap - now
        if wait <= 0.5 then wait = 0 end
        left = math.floor((burst * gap - (full_at - now)) / gap + 1e-6)
        state, life = string.format('%.2f', full_at), full_at - now
    else
        local window, elapsed = math.floor(now / period), now % period
        local current, previous = 0, 0
        local a, b, c = string.match(redis.call('GET', key) or '', '^(%d+) (%d+) (%d+)$')
        if tonumber(a) == window then
            current, previous = tonumber(b), tonumber(c)
        elseif tonumber(a) == window - 1 then
            previous = tonumber(b)
        end
        if algorithm == 'fixed' then previous = 0 end
        local after = current + previous * (1 - elapsed / period) + cost
        left = math.floor(limit - after + 1e-6)
        wait = 0
        if after > limit + 1e-6 then
            if algorithm == 'fixed' then
                wait = period - elapsed
            elseif current + cost <= limit then
                wait = period * (1 - (limit - current - cost) / previous) - elapsed
            else
                wait = period - elapsed + period * (1 - (limit - cost) / current)
            end
            wait = math.max(wait, 1)
        end
        state = string.format('%.0f %.0f %.0f', window, current + cost, previous)
        life = 2 * period
    end
    if wait > 0 then allowed = false end
    new[i] = {state, math.ceil(life / 1000) + 1}
    answer[i] = {left, string.format('%.3f', wait)}
end

if allowed and cost > 0 then
    for i, key in ipairs(KEYS) do
        redis.call('SET', key, new[i][1], 'PX', new[i][2])
    end
end
return answer
