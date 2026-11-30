-- KEYS[1]: leaderboard ZSET
-- KEYS[2]: per-partition PENDING marker key
-- KEYS[3]: per-partition offset checkpoint key
-- KEYS[4]: rebuild-lock fencing key
-- KEYS[5..4+bucketCount]: time-bucketed processed-delta Sets
--
-- ARGV[1]: markerTtlSeconds
-- ARGV[2]: bucketCount (B >= 1)
-- ARGV[3]: batchMaxOffset (-1 if offsets are not tracked)
-- ARGV[4]: lockToken ('' for normal projector batches; active lock token during rebuild)
-- ARGV[5 + i*5 ..]: (offset, deltaId, companyId, points, bucketIndex)

local markerTtl = tonumber(ARGV[1])
if not markerTtl or markerTtl <= 0 then
    return redis.error_reply('marker TTL must be positive')
end

local bucketCount = tonumber(ARGV[2])
if not bucketCount or bucketCount < 1 then
    return redis.error_reply('bucket count must be positive')
end

local batchMaxOffset = tonumber(ARGV[3]) or -1
local lockToken = ARGV[4] or ''
local activeLockToken = redis.call('GET', KEYS[4])
if activeLockToken then
    if activeLockToken ~= lockToken then
        return redis.error_reply('rebuild in progress')
    end
elseif lockToken ~= '' then
    return redis.error_reply('rebuild lock lost')
end

local function advanceCheckpoint(checkpointKey, maxOffset, lastOffset, ttl)
    if maxOffset >= 0 and (lastOffset == nil or maxOffset > lastOffset) then
        redis.call('SET', checkpointKey, tostring(maxOffset), 'EX', ttl)
    end
end

local function chunkedSadd(bucketKey, ids, ttl)
    for startIndex = 1, #ids, 1000 do
        local chunk = {}
        for index = startIndex, math.min(startIndex + 999, #ids) do
            chunk[#chunk + 1] = ids[index]
        end
        redis.call('SADD', bucketKey, unpack(chunk))
    end
    redis.call('EXPIRE', bucketKey, ttl)
end

local function clampedScoreAfter(scoreBefore, deltaPoints)
    local raw = scoreBefore + deltaPoints
    if raw < 0 then
        return 0
    end
    return raw
end

local function verifyRecoveryScores(companies)
    for _, company in ipairs(companies) do
        local scoreValue = redis.call('ZSCORE', KEYS[1], company.companyId)
        local currentScore = scoreValue and tonumber(scoreValue) or 0
        local scoreBefore = tonumber(company.scoreBefore)
        local scoreAfter = clampedScoreAfter(scoreBefore, tonumber(company.deltaPoints))
        if currentScore ~= scoreBefore and currentScore ~= scoreAfter then
            return redis.error_reply('partial delta batch requires reconciliation')
        end
    end
    return nil
end

local function applyCompanyUpdate(companyId, scoreBefore, deltaPoints)
    local scoreAfter = clampedScoreAfter(scoreBefore, deltaPoints)
    local appliedDelta = scoreAfter - scoreBefore
    if appliedDelta == 0 then
        return
    end
    if scoreAfter == 0 then
        redis.call('ZADD', KEYS[1], 0, companyId)
    else
        redis.call('ZINCRBY', KEYS[1], appliedDelta, companyId)
    end
end

local function applyBatch(batch, verifyBefore)
    -- Validate all recovery expectations BEFORE mutating Redis, since Lua errors do not roll back writes.
    if verifyBefore then
        local validationErr = verifyRecoveryScores(batch.companies)
        if validationErr then
            return validationErr
        end
    end

    for _, bucket in ipairs(batch.buckets) do
        chunkedSadd(bucket.key, bucket.ids, markerTtl)
    end

    for _, company in ipairs(batch.companies) do
        local scoreBefore = tonumber(company.scoreBefore)
        local deltaPoints = tonumber(company.deltaPoints)
        if verifyBefore then
            local scoreValue = redis.call('ZSCORE', KEYS[1], company.companyId)
            local currentScore = scoreValue and tonumber(scoreValue) or 0
            if currentScore == scoreBefore then
                applyCompanyUpdate(company.companyId, scoreBefore, deltaPoints)
            end
        else
            applyCompanyUpdate(company.companyId, scoreBefore, deltaPoints)
        end
    end
    return nil
end

local markerValue = redis.call('GET', KEYS[2])
if markerValue then
    local ok, decoded = pcall(cjson.decode, markerValue)
    if not ok or type(decoded) ~= 'table' or decoded.state ~= 'PENDING'
            or type(decoded.buckets) ~= 'table' or type(decoded.companies) ~= 'table' then
        return redis.error_reply('delta marker is malformed')
    end
    local recoveryErr = applyBatch(decoded, true)
    if recoveryErr then
        return recoveryErr
    end
    redis.call('DEL', KEYS[2])
end

local checkpointRaw = redis.call('GET', KEYS[3])
local lastAppliedOffset = checkpointRaw and tonumber(checkpointRaw) or nil

local seen = {}
local byBucket = {}
local hasCandidate = false

for index = 5, #ARGV, 5 do
    local offset = tonumber(ARGV[index])
    local deltaId = ARGV[index + 1]
    local points = tonumber(ARGV[index + 3])
    if not points or points == 0 then
        return redis.error_reply('delta points must be non-zero')
    end
    local bucketIdx = tonumber(ARGV[index + 4])
    if not bucketIdx or bucketIdx < 1 or bucketIdx > bucketCount then
        return redis.error_reply('bucket index out of range')
    end

    local skipByOffset = lastAppliedOffset ~= nil and offset ~= nil and offset >= 0 and offset <= lastAppliedOffset
    if not skipByOffset and not seen[deltaId] then
        seen[deltaId] = true
        local bucketList = byBucket[bucketIdx]
        if not bucketList then
            bucketList = {}
            byBucket[bucketIdx] = bucketList
        end
        bucketList[#bucketList + 1] = {
            deltaId = deltaId,
            companyId = ARGV[index + 2],
            points = points
        }
        hasCandidate = true
    end
end

if not hasCandidate then
    advanceCheckpoint(KEYS[3], batchMaxOffset, lastAppliedOffset, markerTtl)
    return 0
end

local newDeltas = {}
local newIdsByBucket = {}

for bucketIdx = 1, bucketCount do
    local candidateList = byBucket[bucketIdx]
    if candidateList then
        local bucketKey = KEYS[4 + bucketIdx]
        for startIndex = 1, #candidateList, 1000 do
            local chunkIds = {}
            for index = startIndex, math.min(startIndex + 999, #candidateList) do
                chunkIds[#chunkIds + 1] = candidateList[index].deltaId
            end
            local members = redis.call('SMISMEMBER', bucketKey, unpack(chunkIds))
            for index, member in ipairs(members) do
                if member == 0 then
                    local delta = candidateList[startIndex + index - 1]
                    newDeltas[#newDeltas + 1] = delta
                    local ids = newIdsByBucket[bucketIdx]
                    if not ids then
                        ids = {}
                        newIdsByBucket[bucketIdx] = ids
                    end
                    ids[#ids + 1] = delta.deltaId
                end
            end
        end
    end
end

if #newDeltas == 0 then
    advanceCheckpoint(KEYS[3], batchMaxOffset, lastAppliedOffset, markerTtl)
    return 0
end

local companies = {}
local companyOrder = {}
for _, delta in ipairs(newDeltas) do
    local company = companies[delta.companyId]
    if not company then
        local scoreValue = redis.call('ZSCORE', KEYS[1], delta.companyId)
        company = {
            companyId = delta.companyId,
            deltaPoints = 0,
            scoreBefore = scoreValue and tonumber(scoreValue) or 0
        }
        companies[delta.companyId] = company
        companyOrder[#companyOrder + 1] = delta.companyId
    end
    company.deltaPoints = company.deltaPoints + delta.points
end

local companyList = {}
for _, companyId in ipairs(companyOrder) do
    companyList[#companyList + 1] = companies[companyId]
end

local bucketPayloads = {}
for bucketIdx = 1, bucketCount do
    local ids = newIdsByBucket[bucketIdx]
    if ids and #ids > 0 then
        bucketPayloads[#bucketPayloads + 1] = {
            key = KEYS[4 + bucketIdx],
            ids = ids
        }
    end
end

local batch = {
    state = 'PENDING',
    buckets = bucketPayloads,
    companies = companyList
}
redis.call('SET', KEYS[2], cjson.encode(batch), 'EX', markerTtl)
local applyErr = applyBatch(batch, false)
if applyErr then
    return applyErr
end
advanceCheckpoint(KEYS[3], batchMaxOffset, lastAppliedOffset, markerTtl)
redis.call('DEL', KEYS[2])
return #newDeltas
