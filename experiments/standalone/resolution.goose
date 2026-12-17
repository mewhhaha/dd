// Configuration belongs to the host. Worker requests cannot choose
// resolvers, provision addresses, or add certificates to the pool.
import linux.tcp;
import linux.poll;
import trust;
import resolver;

var ca_file: u8[>..] = [];
var resolver_file: u8[>..] = [];
var routes_file: u8[>..] = [];
var roots = trustsource::Snapshot {};
var root_bytes: u8[>..] = [];

fn option(flag: const u8[:], key: const u8[:], i: i64&, argc: i64, path: u8[>..]&) -> bool {
    if path.len > 0 { write_stderr("dd: duplicate HTTPS option\n"); return false; }
    if flag.len > key.len {
        path.append(flag[key.len+1..]);
    } else if i+1 < argc {
        i += 1;
        arg(i,path);
    }
    if path.len == 0 || ascii_starts_with(path[..],"--") {
        write_stderr("dd: missing path for HTTPS option\n");
        return false;
    }
    return true;
}

fn read_config(path: const u8[:], out: u8[>..]&) -> bool {
    if path.len == 0 || path.len > 4095 { return false; }
    var off = path.len;
    while off > 0 && path[off-1] != '/' { off -= 1; }
    if off == 0 { return trustsource::read_source(".",path,out); }
    return trustsource::read_source(path[..max(1,off-1)],path[off..],out);
}

// Re-read the selected bundle on every exchange. Cache only exact matches,
// never continue with the last pool after a failed rotation.
fn load_roots(snapshot: trustsource::Snapshot&, previous: u8[>..]&) -> bool {
    var raw: u8[>..] = [];
    if !read_config(ca_file[..],raw) { return false; }
    let now = time_ns()/1000000000;
    if previous[..] == raw[..] && trustsource::current(snapshot,now) { return true; }
    var next = trustsource::Snapshot { installed:true, .. };
    if !trustsource::parse_bundle(raw[..],now,next) || !trustsource::current(next,now) { return false; }
    snapshot = copy(next);
    previous.clear();
    previous.append(raw);
    return true;
}

struct Address { bytes: u8[16] = [0;16], width: i64 = 0 }
struct Server { ip: Address = Address {}, port: i64 = 53 }
struct Route { start: i64, size: i64, ip: Address, pin: bool }
var servers: Server[>..] = [];
var routes: Route[>..] = [];
var route_text: u8[>..] = [];

fn ipv4(text: const u8[:], dst: u8[:]) -> bool {
    var start: i64 = 0;
    for i in 4 {
        let end = if i == 3 { text.len } else { find_byte(text,'.',start) };
        if end <= start || end-start > 3 || (end-start > 1 && text[start] == '0') { return false; }
        let n = http1::length(text[start..end],10,255);
        if n < 0 { return false; }
        dst[i] = n as u8;
        start = end+1;
    }
    return true;
}

// An unscoped IPv6 address has eight words, with at most one run of
// omitted zero words. The last two words can be written as dotted IPv4.
fn ipv6(text: const u8[:], dst: u8[:]) -> bool {
    if text.len < 2 || text.len > 45 { return false; }
    var pos: i64 = 0;
    var used: i64 = 0;
    var gap: i64 = -1;
    if text[..2] == "::" { gap = 0; pos = 2; }
    while pos < text.len {
        var end = find_byte(text,':',pos);
        if end < 0 { end = text.len; }
        if end == pos || used >= 16 { return false; }
        if end == text.len && find_byte(text,'.',pos) >= 0 {
            if used > 12 || !ipv4(text[pos..],dst[used..used+4]) { return false; }
            used += 4;
            break;
        }
        if end-pos > 4 { return false; }
        let word = http1::length(text[pos..end],16,65535);
        if word < 0 { return false; }
        dst[used] = (word >> 8) as u8;
        dst[used+1] = (word & 255) as u8;
        used += 2;
        if end == text.len { break; }
        pos = end+1;
        if pos == text.len { return false; }
        if text[pos] == ':' {
            if gap >= 0 { return false; }
            gap = used;
            pos += 1;
        }
    }
    if gap < 0 { return used == 16; }
    if used == 16 { return false; }
    for i in used-gap { dst[15-i] = dst[used-1-i]; }
    for i in gap..gap+16-used { dst[i] = 0; }
    return true;
}

fn address(text: const u8[:], ip: Address&) -> bool {
    if find_byte(text,':',0) < 0 {
        ip.width = 4;
        return ipv4(text,ip.bytes[..4]);
    }
    ip.width = 16;
    if !ipv6(text,ip.bytes) { return false; }
    // Never use a mapped IPv4 address as an alternate spelling of a pin.
    return ip.bytes[..12] != "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff";
}

fn public_ipv6(ip: const u8[:]) -> bool {
    // Limit automatic routes to global unicast 2000::/3. Exclude IETF
    // special-use space, both documentation blocks and 6to4.
    if (ip[0] & 224) != 32 { return false; }
    if ip[0] == 32 && ip[1] == 1 && (ip[2] < 2 || (ip[2] == 13 && ip[3] == 184)) { return false; }
    if ip[0] == 32 && ip[1] == 2 { return false; }
    return !(ip[0] == 63 && ip[1] == 255 && ip[2] < 16);
}

fn public_ip(ip: const u8[:]) -> bool {
    let a = ip[0];
    let b = ip[1];
    let c = ip[2];
    if a == 0 || a == 10 || a == 127 || a >= 224 { return false; }
    if a == 100 && b >= 64 && b < 128 { return false; }
    if a == 169 && b == 254 || a == 172 && b >= 16 && b < 32 { return false; }
    if a == 192 && (b == 168 || (b == 0 && (c == 0 || c == 2)) || (b == 88 && c == 99)) { return false; }
    if a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)) { return false; }
    if a == 203 && b == 0 && c == 113 { return false; }
    // Azure's platform virtual address is reachable inside a VNet.
    return ip[..] != "\xa8\x3f\x81\x10";
}

fn add_server(value: const u8[:]) -> bool {
    if value.len == 0 { return false; }
    let colon = find_byte(value,':',0);
    var start: i64 = 0;
    var end = value.len;
    var server = Server {};
    if value[0] == '[' {
        start = 1;
        end = find_byte(value,']',1);
        if end < 2 || colon < 0 || colon >= end { return false; }
        if end+1 < value.len {
            if value[end+1] != ':' { return false; }
            server.port = http1::length(value[end+2..],10,65535);
        }
    } else if colon >= 0 && find_byte(value,':',colon+1) < 0 {
        end = colon;
        server.port = http1::length(value[colon+1..],10,65535);
    }
    if server.port < 1 || !address(value[start..end],server.ip) { return false; }
    if servers.len < 3 { servers.push(server); }
    return true;
}

fn add_route(key: const u8[:], value: const u8[:]) -> bool {
    let colon = find_byte(key,':',0);
    if colon < 1 || !http1::valid_host(key[..colon]) || colon+1 >= key.len ||
       key[colon+1] == '0' || http1::length(key[colon+1..],10,65535) < 1 ||
       value.len == 0 || routes.len >= 1024 { return false; }
    for old in routes {
        if ascii_eq_ignore_case(route_text[old.start..old.start+old.size],key) { return false; }
    }
    let pin = value[0] == '=';
    var ip = Address {};
    let start = if pin { 1 } else { 0 };
    if (pin && servers.len == 0) || !address(value[start..],ip) { return false; }
    routes.push(Route { route_text.len,key.len,ip,pin });
    route_text.append(key);
    return true;
}

fn load_lines(file: const u8[:], dns: bool) -> bool {
    var data: u8[>..] = [];
    if !read_config(file,data) || data.len > 65536 { return false; }
    var pos: i64 = 0;
    while pos < data.len {
        var end = find_byte(data[..],'\n',pos);
        if end < 0 { end = data.len; }
        var stop = pos;
        while stop < end && data[stop] != '#' && data[stop] != ';' { stop += 1; }
        let line = ascii_trim(data[pos..stop]);
        pos = end+1;
        if line.len == 0 { continue; }
        var i: i64 = 0;
        while i < line.len && line[i] != ' ' && line[i] != '\t' { i += 1; }
        let value = ascii_trim(line[i..]);
        if dns {
            if line[..i] == "nameserver" && !add_server(value) { return false; }
        } else if !add_route(line[..i],value) { return false; }
    }
    return if dns { servers.len > 0 } else { routes.len > 0 };
}

fn configure() -> bool {
    if ca_file.len == 0 && routes_file.len == 0 && resolver_file.len == 0 { return true; }
    // Validate before starting listeners. Each fork owns its own cached pool.
    var checked = trustsource::Snapshot {};
    var key: u8[>..] = [];
    if !load_roots(checked,key) { write_stderr("dd: invalid or unreadable HTTPS CA bundle\n"); return false; }
    if resolver_file.len > 0 && !load_lines(resolver_file[..],true) {
        write_stderr("dd: invalid resolver configuration or no usable nameserver\n"); return false;
    }
    if routes_file.len > 0 && !load_lines(routes_file[..],false) {
        write_stderr("dd: invalid HTTPS routes\n"); return false;
    }
    if servers.len == 0 && routes.len == 0 {
        write_stderr("dd: HTTPS needs a resolver or explicit routes\n"); return false;
    }
    return true;
}

fn receive_exact(fd: i64, dst: u8[:], wake: i64, deadline: i64, err: u8[>..]&) -> bool {
    var pos: i64 = 0;
    while pos < dst.len {
        if !ddtcp::await_io(fd,linux::READ,wake,-1,deadline,err) { return false; }
        let n = linux::read(fd,dst[pos..]);
        if n == linux::AGAIN || n == linux::INTR { continue; }
        if n <= 0 { return false; }
        pos += n;
    }
    return true;
}

fn ask(fd: i64, query: const u8[:], wake: i64, deadline: i64, addresses: u8[>..]&) -> bool {
    var err: u8[>..] = [];
    var wire: u8[>..] = [];
    wire.push((query.len >> 8) as u8);
    wire.push((query.len & 255) as u8);
    wire.append(query);
    var pos: i64 = 0;
    while pos < wire.len {
        if !ddtcp::await_io(fd,linux::WRITE,wake,-1,deadline,err) || linux::socket_error(fd) != 0 { return false; }
        let n = linux::write(fd,wire[pos..]);
        if n == linux::AGAIN || n == linux::INTR { continue; }
        if n <= 0 { return false; }
        pos += n;
    }
    var size: u8[2] = [0;2];
    if !receive_exact(fd,size,wake,deadline,err) { return false; }
    let n = resolver::u16be(size,0);
    if n < query.len { return false; }
    var answer: u8[>..] = [];
    answer.resize(n,0);
    return receive_exact(fd,answer[..],wake,deadline,err) &&
           resolver::addresses(answer[..],query,addresses);
}

// Finish TCP selection before starting TLS. A failed connect may try
// another address, but a request is never replayed after sending bytes.
fn connect_ip(ip: const u8[:], port: i64, wake: i64, deadline: i64) -> i64 {
    if clock_ns() >= deadline || linux::wait_one(wake,linux::READ,0) != 0 { return -1; }
    let fd = linux::start_connect(ip,port);
    if fd < 0 { return -1; }
    var error: u8[>..] = [];
    if ddtcp::await_io(fd,linux::WRITE,wake,-1,deadline,error) && linux::socket_error(fd) == 0 { return fd; }
    let _ = linux::close(fd);
    return -1;
}

fn connect_family(host: const u8[:], port: i64, wake: i64, deadline: i64, width: i64,
                  pin: const Address&, selected: Address&) -> i64 {
    var id: u8[2] = [0;2];
    var query: u8[>..] = [];
    let kind = if width == 16 { resolver::AAAA } else { resolver::A };
    if !random_bytes(id) || !resolver::question(host,id,query,kind) { return -1; }
    for server in servers {
        if clock_ns() >= deadline || linux::wait_one(wake,linux::READ,0) != 0 { return -1; }
        let fd = linux::start_connect(server.ip.bytes[..server.ip.width],server.port);
        if fd < 0 { continue; }
        var addresses: u8[>..] = [];
        let ok = ask(fd,query[..],wake,min(deadline,clock_ns()+2000000000),addresses);
        let _ = linux::close(fd);
        if !ok { continue; }
        for i in addresses.len/width {
            let candidate = addresses[width*i..width*i+width];
            if pin.width > 0 {
                if candidate != pin.bytes[..pin.width] { continue; }
            } else if width == 16 {
                if !public_ipv6(candidate) { continue; }
            } else if !public_ip(candidate) { continue; }
            let peer = connect_ip(candidate,port,wake,min(deadline,clock_ns()+2000000000));
            if peer < 0 { continue; }
            selected.width = width;
            copy_from(selected.bytes[..width],candidate);
            return peer;
        }
        return -1;
    }
    return -1;
}

fn route(host: const u8[:], port: i64, wake: i64, deadline: i64, selected: Address&) -> i64 {
    var key: u8[>..] = [];
    key.append(host);
    key.push(':');
    format_int(key,port);
    var pin = Address {};
    for entry in routes {
        if !ascii_eq_ignore_case(route_text[entry.start..entry.start+entry.size],key[..]) { continue; }
        if entry.pin { pin = entry.ip; break; }
        selected = entry.ip;
        return connect_ip(selected.bytes[..selected.width],port,wake,deadline);
    }
    if pin.width > 0 {
        return connect_family(host,port,wake,deadline,pin.width,pin,selected);
    }
    // Reserve time for IPv4 even if the preferred family is unreachable.
    let now = clock_ns();
    let first = now+min((deadline-now)/2,2500000000);
    let fd = connect_family(host,port,wake,first,16,pin,selected);
    if fd >= 0 { return fd; }
    return connect_family(host,port,wake,deadline,4,pin,selected);
}
