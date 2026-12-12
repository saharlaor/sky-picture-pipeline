-- Only wall-clock age uses numbers. Sensor timestamps are decimal u64 strings.
local now = redis.call('TIME')
local age = now[1] * 1000000 + now[2] - tonumber(ARGV[10])
if age >= 30000000 then return 2 end

local previous = redis.call('HGET', KEYS[1], 'timestamp_us')
local incoming = ARGV[3]
if previous and (#incoming < #previous or
    (#incoming == #previous and incoming <= previous)) then
    return 0
end

redis.call('HSET', KEYS[1],
    'sensor_id', ARGV[1], 'seq', ARGV[2], 'timestamp_us', incoming,
    'target_id', ARGV[4], 'range_m', ARGV[5], 'azimuth_deg', ARGV[6],
    'elevation_deg', ARGV[7], 'radial_velocity_mps', ARGV[8],
    'rcs_dbsm', ARGV[9], 'received_at_us', ARGV[10])
redis.call('EXPIRE', KEYS[1], 30)
return 1
