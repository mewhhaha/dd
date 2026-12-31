-- Replays a request file (length-prefixed requests) from a random offset.
local list = {}
local at = 0
function init(args)
  local file = io.open(args[1], "rb")
  while true do
    local size = file:read(9)
    if not size then break end
    list[#list + 1] = file:read(tonumber(size))
  end
  file:close()
end
function request()
  at = at % #list + 1
  return list[at]
end
