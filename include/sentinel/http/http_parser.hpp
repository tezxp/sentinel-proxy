// Strict, incremental HTTP/1.1 message framing.
//
// The parser is split into two pieces that map onto how a proxy actually moves
// bytes:
//   * HeadParser  - incrementally locates and parses a request/response head
//                   (start line + header fields) from a growing buffer.
//   * BodyFramer  - a streaming state machine that, given arbitrary slices of
//                   bytes, reports exactly how many belong to the current
//                   message body (Content-Length, chunked, or read-until-close).
//
// Bodies are never decoded or copied by the framer; the proxy relays the raw
// bytes and only needs to know where each message ends. Ambiguous framing that
// enables request smuggling (Content-Length + Transfer-Encoding, conflicting
// Content-Length values, obs-fold, bare CR/LF, whitespace before ':') is
// rejected.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sentinel::http {

enum class ParseStatus : std::uint8_t { NeedMore, Done, Error };

enum class ParseError : std::uint8_t {
    None,
    BadRequestLine,
    BadStatusLine,
    UnsupportedVersion,
    BadHeader,
    HeadersTooLarge,
    TooManyHeaders,
    BadContentLength,
    ConflictingFraming,
    UnsupportedTransferEncoding,
    BadChunk,
};

[[nodiscard]] std::string_view to_string(ParseError e) noexcept;

struct Header {
    std::string name;
    std::string value;
};

// Shared header-field helpers for request and response heads.
struct MessageHead {
    int version_major = 1;
    int version_minor = 1;
    std::vector<Header> headers;

    // First header with the given name (case-insensitive), if any.
    [[nodiscard]] std::optional<std::string_view> find(std::string_view name) const;
    // True if any comma-separated element of any `name` header equals `token`
    // (case-insensitive), e.g. has_token("Connection", "close").
    [[nodiscard]] bool has_token(std::string_view name, std::string_view token) const;
    // Removes every header with the given name. Returns the number removed.
    std::size_t erase(std::string_view name);
    // Removes hop-by-hop headers (RFC 9110 §7.6.1), including every header
    // nominated by the Connection header. Transfer-Encoding is preserved because
    // the proxy relays chunked bodies verbatim.
    void strip_hop_by_hop();
    [[nodiscard]] bool is_http11_or_later() const noexcept {
        return version_major > 1 || (version_major == 1 && version_minor >= 1);
    }
};

struct RequestHead : MessageHead {
    std::string method;
    std::string target;

    // Persistent connection semantics per RFC 9112 §9.3.
    [[nodiscard]] bool keep_alive() const;
};

struct ResponseHead : MessageHead {
    int status = 0;
    std::string reason;

    [[nodiscard]] bool keep_alive() const;
};

enum class BodyKind : std::uint8_t { None, ContentLength, Chunked, UntilClose };

struct BodyFraming {
    BodyKind kind = BodyKind::None;
    std::uint64_t length = 0;  // valid for ContentLength
};

struct HeadLimits {
    std::size_t max_head_bytes = 16 * 1024;
    std::size_t max_headers = 100;
};

// Incrementally parses a message head from a buffer that always starts at the
// beginning of the message and grows between calls. The end-of-head search
// resumes where the previous call stopped, so total work is O(n).
class HeadParser {
public:
    explicit HeadParser(HeadLimits limits = {}) noexcept : limits_(limits) {}

    ParseStatus parse_request(std::string_view buf, RequestHead& out);
    ParseStatus parse_response(std::string_view buf, ResponseHead& out);

    // Bytes occupied by the head (valid after Done), including the blank line.
    [[nodiscard]] std::size_t head_size() const noexcept { return head_size_; }
    [[nodiscard]] ParseError error() const noexcept { return error_; }
    void reset() noexcept;

private:
    ParseStatus locate(std::string_view buf, bool skip_leading_crlf);
    ParseStatus fail(ParseError e) noexcept {
        error_ = e;
        return ParseStatus::Error;
    }
    ParseStatus parse_fields(std::string_view block, MessageHead& out);

    HeadLimits limits_;
    std::size_t scan_pos_ = 0;
    std::size_t start_ = 0;  // offset of the start line (after skipped CRLFs)
    std::size_t head_size_ = 0;
    ParseError error_ = ParseError::None;
};

// Determines body framing for a request (RFC 9112 §6.3). Requests without
// Content-Length or Transfer-Encoding have no body.
[[nodiscard]] ParseError request_body_framing(const RequestHead& head, BodyFraming& out);

// Determines body framing for a response to a request with `request_method`.
[[nodiscard]] ParseError response_body_framing(const ResponseHead& head,
                                               std::string_view request_method,
                                               BodyFraming& out);

// Streaming body delimiter. Feed it arbitrary slices; it returns how many bytes
// of each slice belong to the body. Once done(), the rest of the slice belongs
// to the next message on the connection.
class BodyFramer {
public:
    BodyFramer() = default;
    explicit BodyFramer(BodyFraming framing, std::size_t max_trailer_bytes = 8 * 1024) noexcept;

    std::size_t consume(std::string_view data) noexcept;
    // Signals that the peer closed the connection. Completes UntilClose bodies;
    // any other unfinished body becomes an error.
    void on_eof() noexcept;

    [[nodiscard]] bool done() const noexcept { return state_ == State::Done; }
    [[nodiscard]] bool failed() const noexcept { return state_ == State::Failed; }
    [[nodiscard]] std::uint64_t bytes_consumed() const noexcept { return consumed_; }
    [[nodiscard]] BodyKind kind() const noexcept { return framing_.kind; }

private:
    enum class State : std::uint8_t {
        Fixed,        // Content-Length data
        UntilClose,   // everything until EOF
        ChunkSize,    // reading hex digits
        ChunkExt,     // chunk extensions / BWS until CR
        ChunkSizeLf,  // expecting LF after chunk-size line
        ChunkData,
        ChunkDataCr,
        ChunkDataLf,
        TrailerStart,  // start of a trailer line or the final CRLF
        TrailerLine,
        TrailerLf,
        FinalLf,
        Done,
        Failed,
    };

    std::size_t consume_chunked(std::string_view data) noexcept;

    BodyFraming framing_{};
    State state_ = State::Done;
    std::uint64_t remaining_ = 0;
    std::uint64_t consumed_ = 0;
    unsigned size_digits_ = 0;
    std::size_t trailer_bytes_ = 0;
    std::size_t max_trailer_bytes_ = 8 * 1024;
};

// Serialises a head (start line + headers + blank line), appending to `out`.
void serialize(const RequestHead& head, std::string& out);
void serialize(const ResponseHead& head, std::string& out);

[[nodiscard]] bool iequals(std::string_view a, std::string_view b) noexcept;
[[nodiscard]] std::string_view default_reason(int status) noexcept;

}  // namespace sentinel::http
