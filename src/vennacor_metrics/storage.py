import json
import re
import socket
import time

from redis import ResponseError
from redis.backoff import NoBackoff
from redis.cluster import RedisCluster
from redis.exceptions import (
    AskError, ClusterDownError, ClusterError, ConnectionError, RedisClusterException, RedisError, TimeoutError,
    TryAgainError,
)
from redis.retry import Retry

from .definition import MetricsError, number

TYPES = ("counter", "gauge", "histogram")

LAYOUT = "1"

SCHEMA = f"""
local layout = table.remove(KEYS, 1)
local version = redis.pcall('GET', layout)
if version and version ~= '{LAYOUT}' then return -4 end
local function set_layout()
    if not version then redis.call('SET', layout, '{LAYOUT}') end
end
""" + """
local function same_list(a, b)
    if not a or not b then return a == b end
    if #a ~= #b then return false end
    for i = 1, #a do
        if a[i] ~= b[i] then return false end
    end
    return true
end

local function compatible(meta, key, other1, other2)
    if redis.call('EXISTS', other1, other2) > 0 then return false end
    local stored = redis.call('HGET', key, '__meta')
    if not stored or stored == meta then return true end
    local old, new = cjson.decode(stored), cjson.decode(meta)
    return old.type == new.type and old.compat == new.compat and same_list(old.labelNames, new.labelNames) and same_list(old.buckets, new.buckets)
end
"""

EXPIRE = """
local function expire(key, series, cutoff, owners)
    local stale = redis.call('ZRANGEBYSCORE', series, '-inf', string.format('(%.17g', cutoff))
    for _, field in ipairs(stale) do
        redis.call('HDEL', key, field)
        redis.call('ZREM', series, field)
        redis.call('HDEL', owners, field)
    end
    return #stale
end
"""

READ_HISTOGRAM = "return {redis.call('HGETALL', KEYS[1]), redis.call('HGETALL', KEYS[2])}"

READ_GAUGE = """
local meta = redis.call('HGET', KEYS[1], '__meta')
if not meta then return {{}, false} end
local definition = cjson.decode(meta)
local ttl = definition.expires
local process
if ttl and ARGV[2] ~= '' then
    for index, label in ipairs(definition.labelNames) do
        if label == 'process' then process = index end
    end
end
if (ARGV[2] == 'shared' and process) or (ARGV[2] == 'local' and not process) then
    return {{}, false}
end
if not ttl then return {redis.call('HGETALL', KEYS[1]), false} end
local live = redis.call('ZRANGEBYSCORE', KEYS[2], tonumber(ARGV[1]) - ttl, '+inf')
if ARGV[2] ~= 'local' then return {redis.call('HGETALL', KEYS[1]), live} end
local fields = {}
for _, field in ipairs(live) do
    local owner = redis.call('HGET', KEYS[3], field)
    if not owner then owner = string.match(cjson.decode(field)[process], '^(.*):%d+$') end
    if owner == ARGV[3] then
        local value = redis.call('HGET', KEYS[1], field)
        if value then
            table.insert(fields, field)
            table.insert(fields, value)
        end
    end
end
if #fields > 0 then
    table.insert(fields, '__meta')
    table.insert(fields, meta)
end
return {fields, false}
"""

PRUNE_EXPIRED = EXPIRE + """
local meta = redis.call('HGET', KEYS[1], '__meta')
local ttl = meta and cjson.decode(meta).expires
if not ttl then return 0 end
local removed = expire(KEYS[1], KEYS[2], tonumber(ARGV[1]) - ttl, KEYS[4])
if removed > 0 and redis.call('HLEN', KEYS[1]) == 1 then
    redis.call('DEL', KEYS[1])
    redis.call('SREM', KEYS[3], KEYS[1])
end
return removed
"""

WRITE = SCHEMA + EXPIRE + """
if not compatible(ARGV[8], KEYS[1], KEYS[4], KEYS[5]) then return -1 end
local limit = tonumber(ARGV[1])
if limit > 0 and not redis.call('ZSCORE', KEYS[3], ARGV[3]) and redis.call('ZCARD', KEYS[3]) >= limit then
    local ttl = tonumber(ARGV[9])
    if not ttl then return 0 end
    expire(KEYS[1], KEYS[3], tonumber(ARGV[2]) - ttl, KEYS[6])
    if redis.call('ZCARD', KEYS[3]) >= limit then return 0 end
end
if ARGV[10] ~= '' then redis.call('HSET', KEYS[6], ARGV[3], ARGV[10]) end
redis.call('ZADD', KEYS[3], ARGV[2], ARGV[3])
redis.call(ARGV[4], KEYS[1], ARGV[5], ARGV[6])
if ARGV[7] ~= '' then redis.call('HINCRBY', KEYS[1], ARGV[7], ARGV[12]) end
if ARGV[13] ~= '' then redis.call('HSETNX', KEYS[1], ARGV[13], ARGV[14]) end
if KEYS[7] then
    local previous = redis.call('HGET', KEYS[7], ARGV[7])
    if not previous or cjson.decode(previous).ts <= cjson.decode(ARGV[11]).ts then
        redis.call('HSET', KEYS[7], ARGV[7], ARGV[11])
    end
end
local stored = redis.call('HGET', KEYS[1], '__meta')
local meta = string.gsub(stored or ARGV[8], ',"expires":[^,}]*', '')
if ARGV[9] ~= '' then meta = string.sub(meta, 1, -2) .. ',"expires":' .. ARGV[9] .. '}' end
if meta ~= stored then redis.call('HSET', KEYS[1], '__meta', meta) end
redis.call('SADD', KEYS[2], KEYS[1])
set_layout()
return 1
"""

REMOVE = SCHEMA + """
if not compatible(ARGV[1], KEYS[1], KEYS[4], KEYS[5]) then return -1 end
if #ARGV == 1 then
    local meta = redis.call('HGET', KEYS[1], '__meta') or ARGV[1]
    if KEYS[7] then redis.call('DEL', KEYS[7]) end
    redis.call('DEL', KEYS[1], KEYS[3], KEYS[6])
    redis.call('HSET', KEYS[1], '__meta', meta)
    redis.call('SADD', KEYS[2], KEYS[1])
    set_layout()
else
    if ARGV[3] == 'histogram' then
        local suffix = ',"labelValues":' .. ARGV[2] .. '}'
        local cursor = '0'
        repeat
            local page = redis.call('HSCAN', KEYS[1], cursor)
            cursor = page[1]
            for i = 1, #page[2], 2 do
                local field = page[2][i]
                if string.sub(field, -#suffix) == suffix then
                    redis.call('HDEL', KEYS[1], field)
                    redis.call('HDEL', KEYS[7], field)
                end
            end
        until cursor == '0'
    else
        redis.call('HDEL', KEYS[1], ARGV[2], '{"b":"created","labelValues":' .. ARGV[2] .. '}')
    end
    redis.call('ZREM', KEYS[3], ARGV[2])
    redis.call('HDEL', KEYS[6], ARGV[2])
end
return 1
"""

PRUNE_FIELDS = """
local i = 2
while i <= #ARGV do
    local score = redis.call('ZSCORE', KEYS[1], ARGV[i])
    local count = tonumber(ARGV[i + 1])
    if score and tonumber(score) < tonumber(ARGV[1]) then
        redis.call('HDEL', KEYS[2], unpack(ARGV, i + 2, i + 1 + count))
        if KEYS[3] then redis.call('HDEL', KEYS[3], unpack(ARGV, i + 2, i + 1 + count)) end
    end
    i = i + 2 + count
end
"""

PRUNE_EMPTY = """
for i = 2, 4 do
    if ARGV[i] == '1' and redis.call('HLEN', KEYS[i]) == 1 and redis.call('HEXISTS', KEYS[i], '__meta') == 1 then
        redis.call('DEL', KEYS[i])
        redis.call('SREM', KEYS[i + 3], KEYS[i])
    end
end
return redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[1])
"""

REPLACE = SCHEMA + """
if not compatible(ARGV[1], KEYS[1], KEYS[4], KEYS[5]) then return -1 end
local first_field = 4
if KEYS[7] then
    local previous = redis.call('HGET', KEYS[6], KEYS[1])
    if previous and tonumber(previous) >= tonumber(ARGV[4]) then return 0 end
    if ARGV[8] == '1' and not compatible(ARGV[5], KEYS[7], KEYS[9], KEYS[10]) then return -2 end
    local limit = tonumber(ARGV[7])
    if ARGV[8] == '1' and limit > 0 and not redis.call('ZSCORE', KEYS[8], ARGV[6]) and redis.call('ZCARD', KEYS[8]) >= limit then return -3 end
    first_field = 9
end
redis.call('DEL', KEYS[1], KEYS[3], KEYS[#KEYS])
redis.call('HSET', KEYS[1], '__meta', ARGV[1])
for i = first_field, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
    if ARGV[3] ~= '' then redis.call('HSET', KEYS[#KEYS], ARGV[i], ARGV[3]) end
    redis.call('ZADD', KEYS[3], ARGV[2], ARGV[i])
end
if KEYS[7] then redis.call('HSET', KEYS[6], KEYS[1], ARGV[4]) end
redis.call('SADD', KEYS[2], KEYS[1])
if KEYS[7] and ARGV[8] == '1' then
    redis.call('HSET', KEYS[7], '__meta', ARGV[5], ARGV[6], ARGV[2])
    redis.call('ZADD', KEYS[8], ARGV[2], ARGV[6])
    redis.call('SADD', KEYS[2], KEYS[7])
end
set_layout()
return 1
"""

FORGET = """
for i = 1, 3 do
    redis.call('DEL', KEYS[i])
    redis.call('SREM', KEYS[i + 3], KEYS[i])
end
redis.call('DEL', KEYS[7], KEYS[9], KEYS[10])
redis.call('HDEL', KEYS[8], KEYS[2])
"""


def encode(value):
    text = json.dumps(value, separators=(",", ":"))
    if "\\u007f" in text:
        text = re.sub(r"\\(?:u007f|.)", lambda m: "\x7f" if m[0] == "\\u007f" else m[0], text)
    return text.replace("/", "\\/")


def encode_meta(d):
    meta = d.meta()
    if d.buckets is None:
        return encode(meta)
    del meta["buckets"]
    return f'{encode(meta)[:-1]},"buckets":[{",".join(map(number, d.buckets))}]}}'


def without_retries(client):
    retry = Retry(NoBackoff(), 0)
    try:
        client.set_retry(retry)
    except AttributeError:
        # BlockingConnectionPool.set_retry fails in older redis-py.
        for connection in client.connection_pool._connections:
            connection.retry = retry
    if hasattr(client, "cluster_error_retry_attempts"):
        # redis-py 5 reads both of these, the second for nodes it connects to later.
        client.cluster_error_retry_attempts = 0
        client.nodes_manager.connection_kwargs["retry"] = retry
    return client


class Storage:
    def __init__(self, client, prefix):
        self.redis = client
        self.refresh_slots = False
        self.prefix = "{" + (prefix.replace("{", "").replace("}", "") or "metrics") + "}"
        self.scripts = {name: client.register_script(lua) for name, lua in [
            ("write", WRITE), ("remove", REMOVE), ("prune_expired", PRUNE_EXPIRED), ("read_gauge", READ_GAUGE), ("read_histogram", READ_HISTOGRAM), ("prune_fields", PRUNE_FIELDS), ("prune_empty", PRUNE_EMPTY), ("replace", REPLACE), ("forget", FORGET),
        ]}

    @property
    def layout_key(self):
        return self.prefix + "layout"

    def check_layout(self):
        try:
            found = self.redis.get(self.layout_key)
        except ResponseError as error:
            if not str(error).startswith("WRONGTYPE"):
                raise
            found = b"not a string"
        if found not in (None, LAYOUT.encode()):
            raise MetricsError(f"Redis key [{self.layout_key}] is [{found.decode(errors='backslashreplace')}], but only layout version {LAYOUT} is supported.")

    def refused_layout(self):
        return MetricsError(f"Redis key [{self.layout_key}] does not hold the supported layout version {LAYOUT}.")

    def queue_script(self, pipe, name, keys, args):
        script = self.scripts[name]
        if isinstance(self.redis, RedisCluster):
            pipe.execute_command("EVAL", script.script, len(keys), *keys, *args)
        else:
            script(keys=keys, args=args, client=pipe)

    def send(self, calls):
        """Sends each script once. A script whose reply was lost may have run, so it is not sent again."""
        if not isinstance(self.redis, RedisCluster):
            pipe = self.redis.pipeline(transaction=False)
            for call in calls:
                self.queue_script(pipe, *call)
            return pipe.execute(raise_on_error=False)
        commands = [("EVAL", self.scripts[name].script, len(keys), *keys, *args) for name, keys, args in calls]
        try:
            if self.refresh_slots:
                self.redis.nodes_manager.initialize()
                self.refresh_slots = False
            # ClusterPipeline resends after a lost reply, so use the pipeline of the node that has every key.
            node = self.redis.get_node_from_key(self.layout_key)
            pipe = self.redis.get_redis_connection(node).pipeline(transaction=False)
            for command in commands:
                pipe.execute_command(*command)
            results = pipe.execute(raise_on_error=False)
        except (ConnectionError, TimeoutError, RedisClusterException):
            self.refresh_slots = True
            raise
        redirected = [i for i, result in enumerate(results) if isinstance(result, (AskError, TryAgainError, ClusterDownError))]
        self.refresh_slots = bool(redirected)
        for i in redirected:
            if isinstance(results[i], ClusterDownError):
                break
            try:
                results[i] = self.redis.execute_command(*commands[i])
            except RedisError as error:
                results[i] = error
                break
            except RedisClusterException:
                break
        return results

    def key(self, type, name):
        return f"{self.prefix}:{type}:{name}"

    def keyset(self, type):
        return f"{self.prefix}{type}_METRIC_KEYS"

    def other_types(self, d):
        return [self.key(t, d.name) for t in TYPES if t != d.type]

    def series_key(self, name):
        return f"{self.prefix}series:{name}"

    def owners_key(self, name):
        return f"{self.prefix}owners:{name}"

    def write(self, writes, now):
        """writes: (definition, label values, value, command, series limit); returns 1 on success, 0 at the series limit, -1 on a schema conflict. Raises on an unknown layout."""
        calls = []
        for d, labels, value, command, limit, *exemplar in writes:
            field = value_field = encode(list(labels))
            keys = [self.layout_key, self.key(d.type, d.name), self.keyset(d.type), self.series_key(d.name), *self.other_types(d), self.owners_key(d.name)]
            if command == "replace":
                calls.append(("replace", keys, [encode_meta(d), now, "", field, number(value)]))
                continue
            if command in ("clear", "remove"):
                if d.type == "histogram":
                    keys.append(self.key("exemplars", d.name))
                args = [encode_meta(d)]
                if command == "remove":
                    args.extend((field, d.type))
                calls.append(("remove", keys, args))
                continue
            initialize = command == "init"
            created_at = value if initialize else now
            if initialize:
                value = 0
            bucket = ""
            if d.type == "histogram":
                if exemplar:
                    keys.append(self.key("exemplars", d.name))
                command = "inc"
                le = next((b for b in d.buckets if value <= b), "+Inf")
                bound = '"+Inf"' if le == "+Inf" else number(le)
                bucket = f'{{"b":{bound},"labelValues":{field}}}'
                value_field = encode({"b": "sum", "labelValues": list(labels)})
            calls.append((
                "write", keys,
                [limit, now if d.expires else int(now), field, "HSET" if command == "set" else "HINCRBYFLOAT", value_field, number(value), bucket, encode_meta(d), d.expires or "",
                 socket.gethostname() if d.expires and "process" in d.label_names else "",
                 exemplar[0] if exemplar else "", int(not initialize),
                 encode({"b": "created", "labelValues": list(labels)}) if d.compat and d.type != "gauge" else "", number(created_at)],
            ))
        results = self.send(calls)
        if -4 in results:
            raise self.refused_layout()
        return results

    def replace_gauge(self, d, rows, minute, now, success=None, limits=(0, 0), complete=True):
        limit, success_limit = limits
        fields = {}
        for labels, value in rows:
            fields[encode(list(labels))] = number(value)
            if limit > 0 and len(fields) > limit:
                raise MetricsError(f"Metric [{d.name}] exceeds its limit of {limit} series.")
        keys = [self.layout_key, self.key("gauge", d.name), self.keyset("gauge"), self.series_key(d.name), *self.other_types(d)]
        args = [encode_meta(d), number(now), socket.gethostname() if d.expires and "process" in d.label_names else ""]
        if success is not None:
            keys.extend([self.prefix + "collection_minutes", self.key("gauge", success.name),
                         self.series_key(success.name), *self.other_types(success)])
            args.extend([minute, encode_meta(success), encode(success.label_values({"gauge": d.short_name})),
                         success_limit, int(complete)])
        for field, value in fields.items():
            args.extend((field, value))
        keys.append(self.owners_key(d.name))
        result = self.scripts["replace"](keys=keys, args=args)
        if result in (-1, -2):
            raise MetricsError(f"Metric [{d.name if result == -1 else success.name}] conflicts with its stored schema.")
        if result == -4:
            raise self.refused_layout()
        if result == -3:
            raise MetricsError(f"Metric [{success.name}] exceeds its limit of {success_limit} series.")

    def lock(self, name, seconds):
        return bool(self.redis.set(f"{self.prefix}lock:{name}", 1, nx=True, ex=seconds))

    def metric_keys(self):
        keys = []
        for type in ("histogram", "gauge", "counter"):
            offset = len(self.key(type, ""))
            for key in self.redis.smembers(self.keyset(type)):
                key = key.decode()
                keys.append((key[offset:], type, key))
        return keys

    def families(self, exemplars=False, *, scope=None):
        self.check_layout()
        now = time.time()
        host = socket.gethostname() if scope == "local" else None
        for name, type, key in sorted(self.metric_keys()):
            if host and type != "gauge":
                continue
            live = None
            examples = []
            if type == "gauge":
                fields, live = self.scripts["read_gauge"](
                    keys=[key, self.series_key(name), self.owners_key(name)], args=[now, scope or "", host or ""],
                )
                pairs = iter(fields)
                raw = {field.decode(): value.decode() for field, value in zip(pairs, pairs)}
            elif exemplars and type == "histogram":
                fields, stored = self.scripts["read_histogram"](keys=[key, self.key("exemplars", name)])
                pairs = iter(fields)
                raw = {field.decode(): value.decode() for field, value in zip(pairs, pairs)}
                pairs = iter(stored)
                examples = list(zip(pairs, pairs))
            else:
                raw = {k.decode(): v.decode() for k, v in self.redis.hgetall(key).items()}
            if "__meta" not in raw:
                continue
            family = json.loads(raw.pop("__meta"))

            if family.get("compat") and type != "gauge":
                family["created"] = {tuple(json.loads(f)["labelValues"]): raw.pop(f) for f in list(raw)
                                     if f.startswith('{"b":"created",')}

            if type != "histogram":
                visible = raw.keys() if live is None else raw.keys() & {member.decode() for member in live}
                series = [(json.loads(field), raw[field]) for field in visible]
                series.sort(key=lambda s: "".join(map(str, s[0])))
                yield {**family, "series": series}
                continue

            bounds = {(number(b),): b for b in family["buckets"]}
            values, labels = {}, {}
            for field, value in raw.items():
                d = json.loads(field, parse_int=lambda n: (n,), parse_float=lambda n: (n,))
                id = tuple(d["labelValues"])
                values.setdefault(id, {})[bounds.get(d["b"], d["b"])] = value
                if d["b"] != "sum":
                    labels.setdefault(id, d["labelValues"])

            for field, example in examples:
                d = json.loads(field, parse_int=lambda n: (n,), parse_float=lambda n: (n,))
                bound = bounds.get(d["b"], d["b"])
                if d["b"] in bounds or d["b"] == "+Inf":
                    family.setdefault("exemplars", {})[tuple(d["labelValues"]), bound] = json.loads(example)
            family["buckets"] = [*family["buckets"], "+Inf"]
            series = []
            for label_values in sorted(labels.values()):
                value = values[tuple(label_values)]
                counts, total = [], 0
                for b in family["buckets"]:
                    total += int(float(value.get(b, 0)))
                    counts.append(total)
                series.append((label_values, counts, value.get("sum")))
            yield {**family, "series": series}

    def forget(self, name):
        self.check_layout()
        keys = [self.key(t, name) for t in TYPES]
        found = any(self.redis.exists(k) for k in keys)
        self.scripts["forget"](keys=[*keys, *(self.keyset(t) for t in TYPES),
                                     self.series_key(name), self.prefix + "collection_minutes", self.key("exemplars", name), self.owners_key(name)])
        return found

    def wipe(self):
        keys = {f"{self.prefix}otlp_start", self.prefix + "collection_minutes"}
        for type in TYPES:
            offset = len(self.key(type, ""))
            for key in self.redis.smembers(self.keyset(type)):
                key = key.decode()
                keys |= {key, self.series_key(key[offset:])}
                if type == "gauge":
                    keys.add(self.owners_key(key[offset:]))
                if type == "histogram":
                    keys.add(self.key("exemplars", key[offset:]))
        keys = [*keys, *map(self.keyset, TYPES), self.layout_key]
        for i in range(0, len(keys), 100):
            self.redis.unlink(*keys[i : i + 100])

    def prune_expired(self, now):
        self.check_layout()
        gauge_keys = self.keyset("gauge")
        prefix = self.key("gauge", "")
        pipe = self.redis.pipeline(transaction=False)
        for key in self.redis.smembers(gauge_keys):
            name = key.decode()[len(prefix):]
            self.queue_script(pipe, "prune_expired", [key, self.series_key(name), gauge_keys, self.owners_key(name)], [now])
        return sum(pipe.execute())

    def prune(self, before):
        pruned = self.prune_expired(time.time())
        for name in sorted({name for name, _, _ in self.metric_keys()}):
            series = self.series_key(name)
            stale = {m.decode() for m in self.redis.zrangebyscore(series, "-inf", f"({before}")}
            if not stale:
                continue
            emptied = []
            for type in TYPES:
                key = self.key(type, name)
                fields = {}
                for field, _ in self.redis.hscan_iter(key, count=1000):
                    field = field.decode()
                    at = field.find(',"labelValues":')
                    member = field if at == -1 else field[at + 15 : -1]
                    if member in stale:
                        fields.setdefault(member, []).append(field)
                items = list(fields.items())
                for i in range(0, len(items), 100):
                    args = [before]
                    for member, names in items[i : i + 100]:
                        args += [member, len(names), *names]
                    keys = [series, key]
                    if type == "histogram":
                        keys.append(self.key("exemplars", name))
                    elif type == "gauge":
                        keys.append(self.owners_key(name))
                    self.scripts["prune_fields"](keys=keys, args=args)
                emptied.append(1 if fields else 0)
            pruned += int(self.scripts["prune_empty"](
                keys=[series, *(self.key(t, name) for t in TYPES), *(self.keyset(t) for t in TYPES)],
                args=[before, *emptied],
            ))
        return pruned
