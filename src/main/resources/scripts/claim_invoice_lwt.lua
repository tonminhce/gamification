-- Atomic CLAIMED -> BIND_DELTA -> EMITTED invoice dedupe state machine (single-key CAS with bounded TTL).
-- KEYS[1]: einv:dedupe-ledger:{dedupeKey}
-- ARGV[1]: action ('CLAIM' | 'BIND_DELTA' | 'REBIND_UNMANIFESTED' | 'RELEASE' | 'EMIT')
--
-- CLAIM args:
--   ARGV[2]: companyId
--   ARGV[3]: sourceId (per-instance fenced token: instanceId:partition:offset)
--   ARGV[4]: nowMs
--   ARGV[5]: ttlMs
--   ARGV[6]: claimLeaseMs
--   Return array: { statusCode, existingCompanyId, storedDeltaId, storedDeltaPoints }
--     1 = CLAIMED_NEW
--     2 = DUPLICATE_EMITTED
--     3 = RECOVERABLE_CLAIMED_UNEMITTED
--     4 = CONFLICT
--     6 = IN_FLIGHT_CLAIMED_BY_OTHER
--
-- BIND_DELTA args (strict owner check; expired lease cannot be silently stolen here):
--   ARGV[2]: nowMs
--   ARGV[3]: claimLeaseMs
--   ARGV[4]: sourceId
--   ARGV[5]: proposedDeltaId
--   ARGV[6]: proposedDeltaPoints (optional; defaults to 0)
--   Return array: { statusCode, boundDeltaIdOrCompany, boundDeltaPoints }
--     0 = MISSING
--     1 = BOUND_NEW
--     2 = ALREADY_BOUND
--     3 = ALREADY_EMITTED
--     6 = IN_FLIGHT_CLAIMED_BY_OTHER
--
-- REBIND_UNMANIFESTED args (recovery when worker crashed between BIND_DELTA and WRITE_MANIFEST):
--   ARGV[2]: nowMs
--   ARGV[3]: expectedOldDeltaId
--   ARGV[4]: sourceId
--   ARGV[5]: newDeltaId
--   Return array: { statusCode, boundDeltaIdOrCompany, boundDeltaPoints }
--     0 = MISSING
--     1 = BOUND_NEW
--     2 = ALREADY_BOUND (existing deltaPoints > 0 or different deltaId)
--     3 = ALREADY_EMITTED
--     6 = IN_FLIGHT_CLAIMED_BY_OTHER
--
-- RELEASE args (cleanup unbound claims owned by sourceId on pre-send abort):
--   ARGV[2]: sourceId
--   Return array: { released (1 or 0) }
--
-- EMIT args:
--   ARGV[2]: reserved ('')
--   ARGV[3]: sourceId
--   ARGV[4]: nowMs
--   ARGV[5]: reserved ('0')
--   ARGV[6]: claimLeaseMs
--   Return array: { statusCode, existingCompanyId }
--     0 = MISSING (key vanished before EMIT)
--     2 = DUPLICATE_EMITTED
--     5 = MARKED_EMITTED
--     6 = NOT_OWNED_OR_EXPIRED

local action = ARGV[1]

if action == 'EMIT' then
    local sourceId = ARGV[3]
    local nowMs = tonumber(ARGV[4])
    local fields = redis.call('HMGET', KEYS[1], 'state', 'companyId', 'sourceId')
    local currentState = fields[1]
    local existingCompany = fields[2] or ''
    local existingSource = fields[3]
    if not currentState then
        return { 0, '' }
    end
    if existingSource == sourceId then
        redis.call('HSET', KEYS[1], 'state', 'EMITTED', 'emittedAtMs', tostring(nowMs))
        return { 5, existingCompany }
    end
    return { currentState == 'EMITTED' and 2 or 6, existingCompany }
end

if action == 'RELEASE' then
    local sourceId = ARGV[2]
    local fields = redis.call('HMGET', KEYS[1], 'state', 'sourceId', 'deltaId')
    if fields[1] == 'CLAIMED' and fields[2] == sourceId and (not fields[3] or fields[3] == '') then
        redis.call('DEL', KEYS[1])
        return { 1 }
    end
    return { 0 }
end

if action == 'BIND_DELTA' then
    local nowMs = tonumber(ARGV[2])
    local sourceId = ARGV[4]
    local proposedDeltaId = ARGV[5]
    local proposedDeltaPoints = tonumber(ARGV[6]) or 0
    if not proposedDeltaId or proposedDeltaId == '' then
        return redis.error_reply('ledger deltaId must not be blank')
    end
    local fields = redis.call('HMGET', KEYS[1], 'state', 'companyId', 'sourceId', 'deltaId', 'deltaPoints')
    local state = fields[1]
    if not state then
        return { 0, '', 0 }
    end
    local storedCompany = fields[2] or ''
    if state == 'EMITTED' then
        return { 3, '', 0 }
    end
    local storedSource = fields[3]
    local existingDeltaId = fields[4]
    local existingDeltaPoints = tonumber(fields[5]) or 0
    if storedSource == sourceId then
        if not existingDeltaId or existingDeltaId == '' then
            if proposedDeltaPoints ~= 0 then
                redis.call('HSET', KEYS[1],
                    'claimedAtMs', tostring(nowMs),
                    'deltaId', proposedDeltaId,
                    'deltaPoints', tostring(proposedDeltaPoints))
            else
                redis.call('HSET', KEYS[1],
                    'claimedAtMs', tostring(nowMs),
                    'deltaId', proposedDeltaId)
            end
            return { 1, proposedDeltaId, proposedDeltaPoints }
        end
        redis.call('HSET', KEYS[1], 'claimedAtMs', tostring(nowMs))
        return { 2, existingDeltaId, existingDeltaPoints }
    end
    return { 6, storedCompany, 0 }
end

if action == 'REBIND_UNMANIFESTED' then
    local nowMs = tonumber(ARGV[2])
    local expectedOldDeltaId = ARGV[3]
    local sourceId = ARGV[4]
    local newDeltaId = ARGV[5]
    if not newDeltaId or newDeltaId == '' then
        return redis.error_reply('ledger newDeltaId must not be blank')
    end
    local fields = redis.call('HMGET', KEYS[1], 'state', 'companyId', 'sourceId', 'deltaId', 'deltaPoints')
    local state = fields[1]
    if not state then
        return { 0, '', 0 }
    end
    local storedCompany = fields[2] or ''
    if state == 'EMITTED' then
        return { 3, '', 0 }
    end
    if fields[3] ~= sourceId then
        return { 6, storedCompany, 0 }
    end
    local existingDeltaId = fields[4] or ''
    local existingDeltaPoints = tonumber(fields[5]) or 0
    if existingDeltaPoints == 0 and (existingDeltaId == expectedOldDeltaId or existingDeltaId == '') then
        redis.call('HSET', KEYS[1],
            'claimedAtMs', tostring(nowMs),
            'deltaId', newDeltaId)
        return { 1, newDeltaId, 0 }
    end
    return { 2, existingDeltaId, existingDeltaPoints }
end

if action ~= 'CLAIM' then
    return redis.error_reply('unsupported ledger action')
end

local companyId = ARGV[2]
local sourceId = ARGV[3]
local nowMs = tonumber(ARGV[4])
local ttlMs = tonumber(ARGV[5])
local leaseMs = tonumber(ARGV[6])

if not ttlMs or ttlMs <= 0 then
    return redis.error_reply('ledger ttlMs must be positive')
end

local fields = redis.call('HMGET', KEYS[1], 'state', 'companyId', 'sourceId', 'claimedAtMs', 'deltaId', 'deltaPoints')
local state = fields[1]
local storedCompany = fields[2]
local storedSource = fields[3]
local claimedAtMs = tonumber(fields[4]) or 0
local storedDeltaId = fields[5] or ''
local storedDeltaPoints = tonumber(fields[6]) or 0

if not state then
    redis.call('HSET', KEYS[1],
        'state', 'CLAIMED',
        'companyId', companyId,
        'sourceId', sourceId,
        'claimedAtMs', tostring(nowMs))
    redis.call('PEXPIRE', KEYS[1], ttlMs)
    return { 1, companyId, '', 0 }
end

if storedCompany ~= companyId then
    return { 4, storedCompany or '', '', 0 }
end

if state == 'EMITTED' then
    return { 2, storedCompany, storedDeltaId, storedDeltaPoints }
end

-- Existing record is still CLAIMED (unemitted). Same owner or expired lease recovers the claim
-- while preserving any previously bound deltaId and deltaPoints so crashes or split-poll retries stay idempotent.
if storedSource == sourceId or (nowMs - claimedAtMs) >= leaseMs then
    redis.call('HSET', KEYS[1],
        'sourceId', sourceId,
        'claimedAtMs', tostring(nowMs))
    return { 3, storedCompany, storedDeltaId, storedDeltaPoints }
end

return { 6, storedCompany, '', 0 }
