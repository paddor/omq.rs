local omq = require("omq")

local ctx = omq.context()
local pull = ctx:socket("pull", { linger = 0, recv_timeout = 1000 })
local push = ctx:socket("push", { linger = 0, send_timeout = 1000 })

local endpoint = pull:bind("inproc://lua-multipart")
push:connect(endpoint)
push:send({ "one", "two", "three" })

local parts = pull:recv_parts()
assert(#parts == 3)
assert(parts[1] == "one")
assert(parts[2] == "two")
assert(parts[3] == "three")

-- A bad part raises before anything is sent.
local ok, err = pcall(function()
  push:send({ "one", 2, "three" })
end)
assert(not ok and string.find(tostring(err), "part 2 must be string, got number", 1, true), err)
push:send("next")
parts = pull:recv_parts()
assert(#parts == 1 and parts[1] == "next", table.concat(parts, ","))

-- A part over the limit costs the whole message, not only the parts up to it.
push:send({ "one", "too large", "three" })
push:send({ "a", "b" })
ok, err = pcall(function()
  pull:recv_parts(4)
end)
assert(not ok and string.find(tostring(err), "exceeded Lua receive limit", 1, true), err)
parts = pull:recv_parts(4)
assert(#parts == 2 and parts[1] == "a" and parts[2] == "b", table.concat(parts, ","))

push:close()
pull:close()
ctx:term()
