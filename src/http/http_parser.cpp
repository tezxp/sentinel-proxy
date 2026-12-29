#include "sentinel/http/http_parser.hpp"

#include <algorithm>
#include <array>
#include <charconv>

namespace sentinel::http {
namespace {

constexpr std::string_view kCrlf = "\r\n";

constexpr bool is_tchar(unsigned char c) noexcept {
    if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
        return true;
    }
    switch (c) {
        case '!': case '#': case '$': case '%': case '&': case '\'': case '*':
        case '+': case '-': case '.': case '^': case '_': case '`': case '|': case '~':
            return true;
        default:
            return false;
    }
}

constexpr bool is_token(std::string_view s) noexcept {
    if (s.empty()) {
        return false;
    }
    return std::all_of(s.begin(), s.end(), [](char c) { return is_tchar(static_cast<unsigned char>(c)); });
}

// field-value characters: HTAB, SP, VCHAR, obs-text. Everything else
// (NUL, bare CR, bare LF, other CTLs, DEL) is rejected.
constexpr bool is_field_char(unsigned char c) noexcept {
    return c == '\t' || c == ' ' || (c >= 0x21 && c <= 0x7E) || c >= 0x80;
}

constexpr bool is_target_char(unsigned char c) noexcept { return c >= 0x21 && c <= 0x7E; }

constexpr char ascii_lower(char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c;
}

constexpr std::string_view trim_ows(std::string_view s) noexcept {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) {
        s.remove_suffix(1);
    }
    return s;
}

// Calls fn(element) for each non-empty, OWS-trimmed element of a comma list.
template <typename Fn>
void for_each_list_element(std::string_view value, Fn&& fn) {
    while (true) {
        const auto comma = value.find(',');
        const auto element = trim_ows(value.substr(0, comma));
        if (!element.empty()) {
            fn(element);
        }
        if (comma == std::string_view::npos) {
            break;
        }
        value.remove_prefix(comma + 1);
    }
}

// Parses "HTTP/x.y". Returns false if malformed.
bool parse_version(std::string_view v, int& major, int& minor) noexcept {
    if (v.size() != 8 || v.substr(0, 5) != "HTTP/" || v[6] != '.') {
        return false;
    }
    const char a = v[5];
    const char b = v[7];
    if (a < '0' || a > '9' || b < '0' || b > '9') {
        return false;
    }
    major = a - '0';
    minor = b - '0';
    return true;
}

bool is_hop_by_hop_name(std::string_view name) noexcept {
    static constexpr std::array<std::string_view, 8> kNames = {
        "connection", "keep-alive", "proxy-connection", "te",
        "trailer",    "upgrade",    "proxy-authenticate", "proxy-authorization"};
    return std::any_of(kNames.begin(), kNames.end(), [&](std::string_view n) { return iequals(n, name); });
}

// Headers that must never be removed via Connection nomination: removing them
// would change message framing or routing and is a known smuggling vector.
bool is_protected_header(std::string_view name) noexcept {
    return iequals(name, "content-length") || iequals(name, "transfer-encoding") || iequals(name, "host");
}

ParseError parse_content_length(const MessageHead& head, bool& present, std::uint64_t& length) {
    present = false;
    bool ok = true;
    for (const auto& h : head.headers) {
        if (!iequals(h.name, "content-length")) {
            continue;
        }
        bool saw_element = false;
        for_each_list_element(h.value, [&](std::string_view element) {
            saw_element = true;
            if (element.size() > 19 ||
                !std::all_of(element.begin(), element.end(), [](char c) { return c >= '0' && c <= '9'; })) {
                ok = false;
                return;
            }
            std::uint64_t v = 0;
            const auto [ptr, ec] = std::from_chars(element.data(), element.data() + element.size(), v);
            if (ec != std::errc{} || ptr != element.data() + element.size()) {
                ok = false;
                return;
            }
            if (present && v != length) {
                ok = false;  // conflicting values
                return;
            }
            present = true;
            length = v;
        });
        if (!saw_element) {
            ok = false;  // empty Content-Length
        }
    }
    return ok ? ParseError::None : ParseError::BadContentLength;
}

// Collects transfer-codings across all Transfer-Encoding headers.
bool collect_transfer_codings(const MessageHead& head, std::vector<std::string_view>& codings) {
    bool present = false;
    for (const auto& h : head.headers) {
        if (!iequals(h.name, "transfer-encoding")) {
            continue;
        }
        present = true;
        for_each_list_element(h.value, [&](std::string_view e) { codings.push_back(e); });
    }
    return present;
}

}  // namespace

std::string_view to_string(ParseError e) noexcept {
    switch (e) {
        case ParseError::None: return "none";
        case ParseError::BadRequestLine: return "bad request line";
        case ParseError::BadStatusLine: return "bad status line";
        case ParseError::UnsupportedVersion: return "unsupported HTTP version";
        case ParseError::BadHeader: return "bad header field";
        case ParseError::HeadersTooLarge: return "header section too large";
        case ParseError::TooManyHeaders: return "too many header fields";
        case ParseError::BadContentLength: return "invalid Content-Length";
        case ParseError::ConflictingFraming: return "conflicting Content-Length and Transfer-Encoding";
        case ParseError::UnsupportedTransferEncoding: return "unsupported Transfer-Encoding";
        case ParseError::BadChunk: return "malformed chunked encoding";
    }
    return "unknown";
}

bool iequals(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (ascii_lower(a[i]) != ascii_lower(b[i])) {
            return false;
        }
    }
    return true;
}

// ------------------------------------------------------------- MessageHead

std::optional<std::string_view> MessageHead::find(std::string_view name) const {
    for (const auto& h : headers) {
        if (iequals(h.name, name)) {
            return std::string_view{h.value};
        }
    }
    return std::nullopt;
}

bool MessageHead::has_token(std::string_view name, std::string_view token) const {
    bool found = false;
    for (const auto& h : headers) {
        if (!iequals(h.name, name)) {
            continue;
        }
        for_each_list_element(h.value, [&](std::string_view e) {
            if (iequals(e, token)) {
                found = true;
            }
        });
    }
    return found;
}

std::size_t MessageHead::erase(std::string_view name) {
    const auto before = headers.size();
    std::erase_if(headers, [&](const Header& h) { return iequals(h.name, name); });
    return before - headers.size();
}

void MessageHead::strip_hop_by_hop() {
    std::vector<std::string> nominated;
    for (const auto& h : headers) {
        if (iequals(h.name, "connection")) {
            for_each_list_element(h.value, [&](std::string_view e) {
                if (!is_protected_header(e)) {
                    nominated.emplace_back(e);
                }
            });
        }
    }
    std::erase_if(headers, [&](const Header& h) {
        if (is_hop_by_hop_name(h.name)) {
            return true;
        }
        return std::any_of(nominated.begin(), nominated.end(),
                           [&](const std::string& n) { return iequals(n, h.name); });
    });
}

bool RequestHead::keep_alive() const {
    if (is_http11_or_later()) {
        return !has_token("connection", "close");
    }
    return has_token("connection", "keep-alive") && !has_token("connection", "close");
}

bool ResponseHead::keep_alive() const {
    if (is_http11_or_later()) {
        return !has_token("connection", "close");
    }
    return has_token("connection", "keep-alive") && !has_token("connection", "close");
}

// -------------------------------------------------------------- HeadParser

void HeadParser::reset() noexcept {
    scan_pos_ = 0;
    start_ = 0;
    head_size_ = 0;
    error_ = ParseError::None;
}

ParseStatus HeadParser::locate(std::string_view buf, bool skip_leading_crlf) {
    if (error_ != ParseError::None) {
        return ParseStatus::Error;
    }
    if (head_size_ != 0) {
        return ParseStatus::Done;
    }
    if (scan_pos_ == 0) {
        // RFC 9112 §2.2: ignore empty lines received before the request-line.
        if (skip_leading_crlf) {
            while (buf.size() >= start_ + 2 && buf.substr(start_, 2) == kCrlf) {
                start_ += 2;
                if (start_ > limits_.max_head_bytes) {
                    return fail(ParseError::HeadersTooLarge);
                }
            }
            if (buf.size() == start_ || (buf.size() == start_ + 1 && buf[start_] == '\r')) {
                return ParseStatus::NeedMore;
            }
        }
        scan_pos_ = start_;
    }

    const std::size_t from = std::max(start_, scan_pos_ >= 3 ? scan_pos_ - 3 : std::size_t{0});
    const auto pos = buf.find("\r\n\r\n", from);
    if (pos == std::string_view::npos) {
        scan_pos_ = std::max(buf.size(), start_ + 1);
        if (buf.size() - start_ > limits_.max_head_bytes) {
            return fail(ParseError::HeadersTooLarge);
        }
        return ParseStatus::NeedMore;
    }
    const std::size_t end = pos + 4;
    if (end - start_ > limits_.max_head_bytes) {
        return fail(ParseError::HeadersTooLarge);
    }
    head_size_ = end;
    return ParseStatus::Done;
}

ParseStatus HeadParser::parse_fields(std::string_view block, MessageHead& out) {
    out.headers.clear();
    while (!block.empty()) {
        const auto eol = block.find(kCrlf);
        const auto line = block.substr(0, eol);
        block.remove_prefix(eol == std::string_view::npos ? block.size() : eol + 2);

        if (line.empty() || line.front() == ' ' || line.front() == '\t') {
            return fail(ParseError::BadHeader);  // empty line inside head or obs-fold
        }
        const auto colon = line.find(':');
        if (colon == std::string_view::npos) {
            return fail(ParseError::BadHeader);
        }
        const auto name = line.substr(0, colon);
        if (!is_token(name)) {
            return fail(ParseError::BadHeader);  // includes whitespace before ':'
        }
        const auto raw_value = line.substr(colon + 1);
        if (!std::all_of(raw_value.begin(), raw_value.end(),
                         [](char c) { return is_field_char(static_cast<unsigned char>(c)); })) {
            return fail(ParseError::BadHeader);
        }
        if (out.headers.size() >= limits_.max_headers) {
            return fail(ParseError::TooManyHeaders);
        }
        out.headers.push_back(Header{std::string(name), std::string(trim_ows(raw_value))});
    }
    return ParseStatus::Done;
}

ParseStatus HeadParser::parse_request(std::string_view buf, RequestHead& out) {
    if (const auto st = locate(buf, /*skip_leading_crlf=*/true); st != ParseStatus::Done) {
        return st;
    }
    std::string_view block = buf.substr(start_, head_size_ - start_ - 4);
    const auto eol = block.find(kCrlf);
    const auto line = block.substr(0, eol);
    block.remove_prefix(eol == std::string_view::npos ? block.size() : eol + 2);

    // request-line = method SP request-target SP HTTP-version
    const auto sp1 = line.find(' ');
    if (sp1 == std::string_view::npos) {
        return fail(ParseError::BadRequestLine);
    }
    const auto sp2 = line.find(' ', sp1 + 1);
    if (sp2 == std::string_view::npos || line.find(' ', sp2 + 1) != std::string_view::npos) {
        return fail(ParseError::BadRequestLine);
    }
    const auto method = line.substr(0, sp1);
    const auto target = line.substr(sp1 + 1, sp2 - sp1 - 1);
    const auto version = line.substr(sp2 + 1);
    if (!is_token(method) || target.empty() ||
        !std::all_of(target.begin(), target.end(),
                     [](char c) { return is_target_char(static_cast<unsigned char>(c)); })) {
        return fail(ParseError::BadRequestLine);
    }
    if (!parse_version(version, out.version_major, out.version_minor)) {
        return fail(ParseError::BadRequestLine);
    }
    if (out.version_major != 1 || out.version_minor > 1) {
        return fail(ParseError::UnsupportedVersion);
    }
    out.method.assign(method);
    out.target.assign(target);

    if (parse_fields(block, out) != ParseStatus::Done) {
        return ParseStatus::Error;
    }
    // RFC 9112 §3.2: HTTP/1.1 requests need exactly one Host header; never more than one.
    const auto host_count = std::count_if(out.headers.begin(), out.headers.end(),
                                          [](const Header& h) { return iequals(h.name, "host"); });
    if (host_count > 1 || (host_count == 0 && out.is_http11_or_later())) {
        return fail(ParseError::BadHeader);
    }
    return ParseStatus::Done;
}

ParseStatus HeadParser::parse_response(std::string_view buf, ResponseHead& out) {
    if (const auto st = locate(buf, /*skip_leading_crlf=*/false); st != ParseStatus::Done) {
        return st;
    }
    std::string_view block = buf.substr(start_, head_size_ - start_ - 4);
    const auto eol = block.find(kCrlf);
    const auto line = block.substr(0, eol);
    block.remove_prefix(eol == std::string_view::npos ? block.size() : eol + 2);

    // status-line = HTTP-version SP status-code SP [ reason-phrase ]
    if (line.size() < 12 || line[8] != ' ') {
        return fail(ParseError::BadStatusLine);
    }
    if (!parse_version(line.substr(0, 8), out.version_major, out.version_minor)) {
        return fail(ParseError::BadStatusLine);
    }
    if (out.version_major != 1) {
        return fail(ParseError::UnsupportedVersion);
    }
    const auto code = line.substr(9, 3);
    if (!std::all_of(code.begin(), code.end(), [](char c) { return c >= '0' && c <= '9'; })) {
        return fail(ParseError::BadStatusLine);
    }
    out.status = (code[0] - '0') * 100 + (code[1] - '0') * 10 + (code[2] - '0');
    if (out.status < 100 || out.status > 599) {
        return fail(ParseError::BadStatusLine);
    }
    auto reason = line.substr(12);
    if (!reason.empty()) {
        if (reason.front() != ' ') {
            return fail(ParseError::BadStatusLine);
        }
        reason.remove_prefix(1);
    }
    if (!std::all_of(reason.begin(), reason.end(),
                     [](char c) { return is_field_char(static_cast<unsigned char>(c)); })) {
        return fail(ParseError::BadStatusLine);
    }
    out.reason.assign(reason);
    return parse_fields(block, out);
}

// ----------------------------------------------------------------- framing

ParseError request_body_framing(const RequestHead& head, BodyFraming& out) {
    bool cl_present = false;
    std::uint64_t cl = 0;
    if (const auto e = parse_content_length(head, cl_present, cl); e != ParseError::None) {
        return e;
    }
    std::vector<std::string_view> codings;
    const bool te_present = collect_transfer_codings(head, codings);
    if (te_present) {
        if (cl_present) {
            return ParseError::ConflictingFraming;
        }
        if (!head.is_http11_or_later()) {
            return ParseError::UnsupportedTransferEncoding;
        }
        // The final coding of a request MUST be chunked (RFC 9112 §6.3), and
        // chunked must not be applied more than once.
        const auto chunked_count =
            std::count_if(codings.begin(), codings.end(), [](std::string_view c) { return iequals(c, "chunked"); });
        if (codings.empty() || !iequals(codings.back(), "chunked") || chunked_count != 1) {
            return ParseError::UnsupportedTransferEncoding;
        }
        out = BodyFraming{BodyKind::Chunked, 0};
        return ParseError::None;
    }
    if (cl_present && cl > 0) {
        out = BodyFraming{BodyKind::ContentLength, cl};
    } else {
        out = BodyFraming{BodyKind::None, 0};
    }
    return ParseError::None;
}

ParseError response_body_framing(const ResponseHead& head, std::string_view request_method, BodyFraming& out) {
    if (iequals(request_method, "HEAD") || (head.status >= 100 && head.status < 200) || head.status == 204 ||
        head.status == 304) {
        out = BodyFraming{BodyKind::None, 0};
        return ParseError::None;
    }
    bool cl_present = false;
    std::uint64_t cl = 0;
    if (const auto e = parse_content_length(head, cl_present, cl); e != ParseError::None) {
        return e;
    }
    std::vector<std::string_view> codings;
    if (collect_transfer_codings(head, codings)) {
        if (cl_present) {
            return ParseError::ConflictingFraming;
        }
        if (!codings.empty() && iequals(codings.back(), "chunked")) {
            out = BodyFraming{BodyKind::Chunked, 0};
        } else {
            out = BodyFraming{BodyKind::UntilClose, 0};
        }
        return ParseError::None;
    }
    if (cl_present) {
        out = cl > 0 ? BodyFraming{BodyKind::ContentLength, cl} : BodyFraming{BodyKind::None, 0};
        return ParseError::None;
    }
    out = BodyFraming{BodyKind::UntilClose, 0};
    return ParseError::None;
}

// -------------------------------------------------------------- BodyFramer

BodyFramer::BodyFramer(BodyFraming framing, std::size_t max_trailer_bytes) noexcept
    : framing_(framing), max_trailer_bytes_(max_trailer_bytes) {
    switch (framing.kind) {
        case BodyKind::None:
            state_ = State::Done;
            break;
        case BodyKind::ContentLength:
            remaining_ = framing.length;
            state_ = remaining_ == 0 ? State::Done : State::Fixed;
            break;
        case BodyKind::Chunked:
            state_ = State::ChunkSize;
            break;
        case BodyKind::UntilClose:
            state_ = State::UntilClose;
            break;
    }
}

std::size_t BodyFramer::consume(std::string_view data) noexcept {
    switch (state_) {
        case State::Done:
        case State::Failed:
            return 0;
        case State::Fixed: {
            const auto take = static_cast<std::size_t>(std::min<std::uint64_t>(remaining_, data.size()));
            remaining_ -= take;
            consumed_ += take;
            if (remaining_ == 0) {
                state_ = State::Done;
            }
            return take;
        }
        case State::UntilClose:
            consumed_ += data.size();
            return data.size();
        default:
            return consume_chunked(data);
    }
}

void BodyFramer::on_eof() noexcept {
    if (state_ == State::UntilClose) {
        state_ = State::Done;
    } else if (state_ != State::Done) {
        state_ = State::Failed;
    }
}

std::size_t BodyFramer::consume_chunked(std::string_view data) noexcept {
    std::size_t i = 0;
    const auto fail_at = [&](std::size_t at) {
        state_ = State::Failed;
        consumed_ += at;
        return at;
    };
    while (i < data.size() && state_ != State::Done) {
        const auto c = static_cast<unsigned char>(data[i]);
        switch (state_) {
            case State::ChunkSize: {
                int digit = -1;
                if (c >= '0' && c <= '9') {
                    digit = c - '0';
                } else if (c >= 'a' && c <= 'f') {
                    digit = c - 'a' + 10;
                } else if (c >= 'A' && c <= 'F') {
                    digit = c - 'A' + 10;
                }
                if (digit >= 0) {
                    if (++size_digits_ > 15) {
                        return fail_at(i);  // would overflow / absurd size
                    }
                    remaining_ = (remaining_ << 4) | static_cast<std::uint64_t>(digit);
                    ++i;
                } else if (size_digits_ == 0) {
                    return fail_at(i);
                } else if (c == '\r') {
                    state_ = State::ChunkSizeLf;
                    ++i;
                } else if (c == ';' || c == ' ' || c == '\t') {
                    state_ = State::ChunkExt;
                    ++i;
                } else {
                    return fail_at(i);
                }
                break;
            }
            case State::ChunkExt:
                if (c == '\r') {
                    state_ = State::ChunkSizeLf;
                } else if (!is_field_char(c)) {
                    return fail_at(i);
                }
                ++i;
                break;
            case State::ChunkSizeLf:
                if (c != '\n') {
                    return fail_at(i);
                }
                ++i;
                size_digits_ = 0;
                state_ = remaining_ == 0 ? State::TrailerStart : State::ChunkData;
                break;
            case State::ChunkData: {
                const auto take =
                    static_cast<std::size_t>(std::min<std::uint64_t>(remaining_, data.size() - i));
                remaining_ -= take;
                i += take;
                if (remaining_ == 0) {
                    state_ = State::ChunkDataCr;
                }
                break;
            }
            case State::ChunkDataCr:
                if (c != '\r') {
                    return fail_at(i);
                }
                ++i;
                state_ = State::ChunkDataLf;
                break;
            case State::ChunkDataLf:
                if (c != '\n') {
                    return fail_at(i);
                }
                ++i;
                state_ = State::ChunkSize;
                break;
            case State::TrailerStart:
                if (c == '\r') {
                    state_ = State::FinalLf;
                } else if (c == ' ' || c == '\t' || !is_tchar(c)) {
                    return fail_at(i);
                } else {
                    state_ = State::TrailerLine;
                    ++trailer_bytes_;
                }
                ++i;
                break;
            case State::TrailerLine:
                if (++trailer_bytes_ > max_trailer_bytes_) {
                    return fail_at(i);
                }
                if (c == '\r') {
                    state_ = State::TrailerLf;
                } else if (!is_field_char(c)) {
                    return fail_at(i);
                }
                ++i;
                break;
            case State::TrailerLf:
                if (c != '\n') {
                    return fail_at(i);
                }
                ++i;
                state_ = State::TrailerStart;
                break;
            case State::FinalLf:
                if (c != '\n') {
                    return fail_at(i);
                }
                ++i;
                state_ = State::Done;
                break;
            default:
                return fail_at(i);
        }
    }
    consumed_ += i;
    return i;
}

// ------------------------------------------------------------ serialisation

namespace {
void append_headers(const MessageHead& head, std::string& out) {
    for (const auto& h : head.headers) {
        out.append(h.name);
        out.append(": ");
        out.append(h.value);
        out.append(kCrlf);
    }
    out.append(kCrlf);
}

void append_version(const MessageHead& head, std::string& out) {
    out.append("HTTP/");
    out.push_back(static_cast<char>('0' + head.version_major));
    out.push_back('.');
    out.push_back(static_cast<char>('0' + head.version_minor));
}
}  // namespace

void serialize(const RequestHead& head, std::string& out) {
    out.append(head.method);
    out.push_back(' ');
    out.append(head.target);
    out.push_back(' ');
    append_version(head, out);
    out.append(kCrlf);
    append_headers(head, out);
}

void serialize(const ResponseHead& head, std::string& out) {
    append_version(head, out);
    out.push_back(' ');
    const int s = head.status;
    out.push_back(static_cast<char>('0' + (s / 100) % 10));
    out.push_back(static_cast<char>('0' + (s / 10) % 10));
    out.push_back(static_cast<char>('0' + s % 10));
    out.push_back(' ');
    out.append(head.reason);
    out.append(kCrlf);
    append_headers(head, out);
}

std::string_view default_reason(int status) noexcept {
    switch (status) {
        case 100: return "Continue";
        case 200: return "OK";
        case 204: return "No Content";
        case 400: return "Bad Request";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 408: return "Request Timeout";
        case 413: return "Content Too Large";
        case 429: return "Too Many Requests";
        case 431: return "Request Header Fields Too Large";
        case 500: return "Internal Server Error";
        case 501: return "Not Implemented";
        case 502: return "Bad Gateway";
        case 503: return "Service Unavailable";
        case 504: return "Gateway Timeout";
        case 505: return "HTTP Version Not Supported";
        default: return "Unknown";
    }
}

}  // namespace sentinel::http
