"""An incremental HTTP/1.1 response parser: feed it bytes as they arrive.

Handles `Content-Length`, `Transfer-Encoding: chunked` (trailers skipped),
bodies delimited by the connection closing, responses that never have a body
(to HEAD, 1xx, 204, 304), and interim 1xx responses (skipped, so a server's
`100 Continue` is harmless). Decides whether the connection may be reused.
"""

from .message import Header, HttpResponse, _lower, find_header, str_index


comptime _HEAD = 0
comptime _LEN = 1
comptime _CHUNK_SIZE = 2
comptime _CHUNK_DATA = 3
comptime _CHUNK_CRLF = 4
comptime _TRAILERS = 5
comptime _CLOSE = 6
comptime _DONE = 7

comptime MAX_HEAD_BYTES: Int = 64 * 1024


def _find_crlf(buf: List[UInt8], start: Int) -> Int:
    var i = start
    while i + 1 < len(buf):
        if buf[i] == 13 and buf[i + 1] == 10:
            return i
        i += 1
    return -1


def _find_head_end(buf: List[UInt8], start: Int) -> Int:
    var i = start
    while i + 3 < len(buf):
        if buf[i] == 13 and buf[i + 1] == 10 and buf[i + 2] == 13 and buf[i + 3] == 10:
            return i
        i += 1
    return -1


def _trim(s: String) -> String:
    return String(s.strip())


def _span_str(buf: List[UInt8], a: Int, b: Int) -> String:
    return String(from_utf8_lossy=Span(buf)[a:b])


def _hex(s: String) raises -> Int:
    var n = 0
    var digits = 0
    for b in s.as_bytes():
        var v: Int
        if b >= UInt8(ord("0")) and b <= UInt8(ord("9")):
            v = Int(b) - ord("0")
        elif b >= UInt8(ord("a")) and b <= UInt8(ord("f")):
            v = Int(b) - ord("a") + 10
        elif b >= UInt8(ord("A")) and b <= UInt8(ord("F")):
            v = Int(b) - ord("A") + 10
        else:
            raise Error("evloop.http: bad chunk size: " + s)
        n = n * 16 + v
        digits += 1
        if digits > 15:
            raise Error("evloop.http: chunk size too large: " + s)
    if digits == 0:
        raise Error("evloop.http: empty chunk size")
    return n


struct ResponseParser(Movable):
    var _state: Int
    var _remaining: Int
    var _head_request: Bool
    var _consumed: Int
    """Bytes consumed so far: 0 means the server sent nothing at all."""
    var keep_alive: Bool
    """Whether the connection may carry another request once this one is done."""
    var resp: HttpResponse

    def __init__(out self, head_request: Bool = False):
        self._state = _HEAD
        self._remaining = 0
        self._head_request = head_request
        self._consumed = 0
        self.keep_alive = True
        self.resp = HttpResponse()

    def started(self) -> Bool:
        """Whether any byte of a response arrived."""
        return self._consumed > 0

    def done(self) -> Bool:
        return self._state == _DONE

    def feed(mut self, mut buf: List[UInt8], eof: Bool) raises -> Bool:
        """Consume what it can from the front of `buf`; True once the response is complete.

        `eof` says the peer closed: that completes a close-delimited body and
        is an error anywhere else.
        """
        var pos = 0
        while self._state != _DONE:
            var before = pos
            pos = self._step(buf, pos, eof)
            if pos == before and self._state != _DONE:
                break
        self._consumed += pos
        if pos > 0:
            if pos >= len(buf):
                buf.clear()
            else:
                var rest = List[UInt8](Span(buf)[pos:])
                swap(buf, rest)
        if self._state == _CLOSE and eof:
            self._state = _DONE
        if eof and self._state != _DONE:
            raise Error(
                "evloop.http: connection closed before the response was"
                " complete"
            )
        return self._state == _DONE

    def _step(mut self, mut buf: List[UInt8], pos: Int, eof: Bool) raises -> Int:
        if self._state == _HEAD:
            var end = _find_head_end(buf, pos)
            if end < 0:
                if len(buf) - pos > MAX_HEAD_BYTES:
                    raise Error("evloop.http: response head too large")
                return pos
            self._head(buf, pos, end)
            return end + 4
        if self._state == _LEN or self._state == _CHUNK_DATA:
            var n = min(self._remaining, len(buf) - pos)
            if n > 0:
                self.resp.body.extend(Span(buf)[pos : pos + n])
                self._remaining -= n
            if self._remaining == 0:
                self._state = _DONE if self._state == _LEN else _CHUNK_CRLF
            return pos + n
        if self._state == _CHUNK_CRLF:
            if len(buf) - pos < 2:
                return pos
            if buf[pos] != 13 or buf[pos + 1] != 10:
                raise Error("evloop.http: missing CRLF after a chunk")
            self._state = _CHUNK_SIZE
            return pos + 2
        if self._state == _CHUNK_SIZE:
            var e = _find_crlf(buf, pos)
            if e < 0:
                if len(buf) - pos > 1024:
                    raise Error("evloop.http: chunk size line too long")
                return pos
            var line = _span_str(buf, pos, e)
            var semi = str_index(line, ";")
            if semi >= 0:
                var bare = String(line[byte=:semi])
                line = bare^
            var size = _hex(_trim(line))
            if size == 0:
                self._state = _TRAILERS
            else:
                self._remaining = size
                self._state = _CHUNK_DATA
            return e + 2
        if self._state == _TRAILERS:
            var e = _find_crlf(buf, pos)
            if e < 0:
                return pos
            if e == pos:
                self._state = _DONE
            return e + 2
        if self._state == _CLOSE:
            if len(buf) > pos:
                self.resp.body.extend(Span(buf)[pos:])
            return len(buf)
        return pos

    def _head(mut self, buf: List[UInt8], start: Int, end: Int) raises:
        var line_end = _find_crlf(buf, start)
        var status_line = _span_str(buf, start, line_end)
        if not status_line.startswith("HTTP/1."):
            raise Error("evloop.http: not an HTTP/1.x response: " + status_line)
        var v11 = status_line.startswith("HTTP/1.1")
        var sp = str_index(status_line, " ")
        if sp < 0 or status_line.byte_length() < sp + 4:
            raise Error("evloop.http: bad status line: " + status_line)
        var status = Int(String(status_line[byte = sp + 1 : sp + 4]))
        var headers = List[Header]()
        var p = line_end + 2
        while p < end:
            var e = _find_crlf(buf, p)
            if e < 0 or e > end:
                e = end
            var line = _span_str(buf, p, e)
            var colon = str_index(line, ":")
            if colon > 0:
                headers.append(
                    Header(
                        _trim(String(line[byte=:colon])),
                        _trim(String(line[byte = colon + 1 :])),
                    )
                )
            p = e + 2
        if status >= 100 and status < 200 and status != 101:
            return  # interim: stay in _HEAD for the real response
        self.resp.status = status
        self.resp.reason = (
            _trim(String(status_line[byte = sp + 4 :])) if status_line.byte_length()
            > sp + 4 else String()
        )
        self.resp.headers = headers^
        var conn = _lower(self.resp.header("connection"))
        self.keep_alive = (
            str_index(conn, "close") < 0 if v11 else str_index(conn, "keep-alive") >= 0
        )
        var te = _lower(self.resp.header("transfer-encoding"))
        var cl = self.resp.header("content-length")
        if self._head_request or status == 204 or status == 304 or status == 101:
            self._state = _DONE
        elif str_index(te, "chunked") >= 0:
            self._state = _CHUNK_SIZE
        elif cl:
            var n: Int
            try:
                n = Int(cl)
            except:
                raise Error("evloop.http: bad Content-Length: " + cl)
            if n < 0:
                raise Error("evloop.http: bad Content-Length: " + cl)
            self._remaining = n
            self.resp.body.reserve(n)
            self._state = _DONE if n == 0 else _LEN
        else:
            self._state = _CLOSE
            self.keep_alive = False
