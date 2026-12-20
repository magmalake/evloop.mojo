"""URLs, headers, requests and responses for the HTTP/1.1 client."""


def str_index(s: String, sub: String, start: Int = 0) -> Int:
    """Byte index of `sub` in `s` at or after `start`, or -1 (`String.find` gives an `Optional`).
    """
    var i = s.find(sub, start)
    return i.value() if i else -1


def _lower(s: String) -> String:
    var b = List[UInt8](s.as_bytes())
    for i in range(len(b)):
        if b[i] >= UInt8(ord("A")) and b[i] <= UInt8(ord("Z")):
            b[i] += 32
    return String(unsafe_from_utf8=Span(b))


@fieldwise_init
struct Header(Copyable, ImplicitlyCopyable, Movable, Writable):
    var name: String
    var value: String

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.name, ": ", self.value)


def find_header(headers: List[Header], name: String) -> Int:
    """Index of the first header called `name` (any case), or -1."""
    var want = _lower(name)
    for i in range(len(headers)):
        if _lower(headers[i].name) == want:
            return i
    return -1


struct Url(Copyable, Movable, Writable):
    """An absolute `http://` or `https://` URL, split for a request."""

    var scheme: String
    var host: String
    """Without brackets for an IPv6 literal."""
    var port: UInt16
    var target: String
    """Path and query, starting with `/`."""

    def __init__(out self, url: String) raises:
        var rest: String
        if url.startswith("https://"):
            self.scheme = "https"
            rest = String(url[byte=8:])
            self.port = 443
        elif url.startswith("http://"):
            self.scheme = "http"
            rest = String(url[byte=7:])
            self.port = 80
        else:
            raise Error("evloop.http: not an http(s) URL: " + url)
        var slash = str_index(rest, "/")
        var q = str_index(rest, "?")
        if q >= 0 and (slash < 0 or q < slash):
            slash = q
        var authority = String(rest[byte=:slash]) if slash >= 0 else rest
        self.target = String(rest[byte=slash:]) if slash >= 0 else String("/")
        if self.target.startswith("?"):
            var t = "/" + self.target
            self.target = t^
        if str_index(authority, "@") >= 0:
            raise Error("evloop.http: credentials in URLs are not supported")
        if authority.startswith("["):
            var close = str_index(authority, "]")
            if close < 0:
                raise Error("evloop.http: bad IPv6 host in " + url)
            self.host = String(authority[byte=1:close])
            var after = String(authority[byte = close + 1 :])
            if after.startswith(":"):
                self.port = UInt16(Int(String(after[byte=1:])))
        else:
            var colon = str_index(authority, ":")
            if colon >= 0:
                self.host = String(authority[byte=:colon])
                self.port = UInt16(Int(String(authority[byte = colon + 1 :])))
            else:
                self.host = authority
        if not self.host:
            raise Error("evloop.http: no host in " + url)

    def is_tls(self) -> Bool:
        return self.scheme == "https"

    def authority(self) -> String:
        """`host[:port]` as the `Host` header wants it (port only when not the default).
        """
        var h = (
            "[" + self.host + "]" if str_index(self.host, ":") >= 0 else self.host
        )
        var default = UInt16(443) if self.is_tls() else UInt16(80)
        if self.port != default:
            h += ":" + String(self.port)
        return h^

    def pool_key(self) -> String:
        return self.scheme + "://" + self.host + ":" + String(self.port)

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.scheme, "://", self.authority(), self.target)


struct HttpRequest(Copyable, Movable):
    var method: String
    var url: Url
    var headers: List[Header]
    var body: List[UInt8]

    def __init__(
        out self,
        method: String,
        url: String,
        var headers: List[Header] = List[Header](),
        var body: List[UInt8] = List[UInt8](),
    ) raises:
        self.method = method
        self.url = Url(url)
        self.headers = headers^
        self.body = body^

    @staticmethod
    def get(url: String, var headers: List[Header] = List[Header]()) raises -> HttpRequest:
        return HttpRequest("GET", url, headers^)

    def idempotent(self) -> Bool:
        """Safe to send again after a dead pooled connection ate it (RFC 9110 §9.2.2).
        """
        return (
            self.method == "GET"
            or self.method == "HEAD"
            or self.method == "PUT"
            or self.method == "DELETE"
            or self.method == "OPTIONS"
        )

    def encode(self) -> List[UInt8]:
        """The request as sent: head, then body. Adds `Host`, `Content-Length` and `User-Agent` unless given.
        """
        var head = String(self.method, " ", self.url.target, " HTTP/1.1\r\n")
        if find_header(self.headers, "host") < 0:
            head += "Host: " + self.url.authority() + "\r\n"
        if find_header(self.headers, "user-agent") < 0:
            head += "User-Agent: evloop.mojo/0.1\r\n"
        if (
            find_header(self.headers, "content-length") < 0
            and find_header(self.headers, "transfer-encoding") < 0
            and (
                len(self.body) > 0
                or self.method == "POST"
                or self.method == "PUT"
            )
        ):
            head += "Content-Length: " + String(len(self.body)) + "\r\n"
        for h in self.headers:
            head += h.name + ": " + h.value + "\r\n"
        head += "\r\n"
        var out = List[UInt8](capacity=head.byte_length() + len(self.body))
        out.extend(head.as_bytes())
        out.extend(Span(self.body))
        return out^


struct HttpResponse(Copyable, Movable):
    var status: Int
    var reason: String
    var headers: List[Header]
    var body: List[UInt8]

    def __init__(out self):
        self.status = 0
        self.reason = String()
        self.headers = List[Header]()
        self.body = List[UInt8]()

    def header(self, name: String) -> String:
        """The first header called `name` (any case), or ""."""
        var i = find_header(self.headers, name)
        return self.headers[i].value if i >= 0 else String()

    def ok(self) -> Bool:
        return self.status >= 200 and self.status < 300

    def text(self) -> String:
        return String(from_utf8_lossy=Span(self.body))
