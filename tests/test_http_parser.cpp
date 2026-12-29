#include <gtest/gtest.h>

#include <string>

#include "sentinel/http/http_parser.hpp"

using namespace sentinel::http;

namespace {

ParseStatus parse_req(std::string_view text, RequestHead& out, ParseError* err = nullptr) {
    HeadParser p;
    const auto st = p.parse_request(text, out);
    if (err != nullptr) {
        *err = p.error();
    }
    return st;
}

ParseError req_error(std::string_view text) {
    RequestHead h;
    ParseError e = ParseError::None;
    EXPECT_EQ(parse_req(text, h, &e), ParseStatus::Error) << text;
    return e;
}

ParseError framing_of(std::string_view text, BodyFraming& f) {
    RequestHead h;
    EXPECT_EQ(parse_req(text, h), ParseStatus::Done) << text;
    return request_body_framing(h, f);
}

}  // namespace

// ------------------------------------------------------------------ heads

TEST(HttpParser, ParsesSimpleRequest) {
    const std::string raw = "GET /a/b?c=d HTTP/1.1\r\nHost: example.com\r\nX-Thing:  spaced value \t\r\n\r\n";
    RequestHead h;
    HeadParser p;
    ASSERT_EQ(p.parse_request(raw, h), ParseStatus::Done);
    EXPECT_EQ(p.head_size(), raw.size());
    EXPECT_EQ(h.method, "GET");
    EXPECT_EQ(h.target, "/a/b?c=d");
    EXPECT_EQ(h.version_major, 1);
    EXPECT_EQ(h.version_minor, 1);
    ASSERT_EQ(h.headers.size(), 2U);
    EXPECT_EQ(h.find("host").value(), "example.com");
    EXPECT_EQ(h.find("X-THING").value(), "spaced value");  // OWS trimmed, case-insensitive
    EXPECT_FALSE(h.find("missing").has_value());
}

TEST(HttpParser, IncrementalByteByByteMatchesWholeParse) {
    const std::string raw =
        "POST /upload HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nhello";
    HeadParser p;
    RequestHead h;
    std::string buf;
    ParseStatus st = ParseStatus::NeedMore;
    std::size_t fed = 0;
    while (st == ParseStatus::NeedMore && fed < raw.size()) {
        buf.push_back(raw[fed++]);
        st = p.parse_request(buf, h);
    }
    ASSERT_EQ(st, ParseStatus::Done);
    EXPECT_EQ(p.head_size(), raw.size() - 5);
    EXPECT_EQ(fed, raw.size() - 5) << "parser must complete exactly at the blank line";
    EXPECT_EQ(h.method, "POST");
    EXPECT_EQ(h.find("content-length").value(), "5");
}

TEST(HttpParser, NeedMoreUntilBlankLine) {
    RequestHead h;
    HeadParser p;
    EXPECT_EQ(p.parse_request("GET / HTTP/1.1\r\nHost: x\r\n", h), ParseStatus::NeedMore);
    EXPECT_EQ(p.parse_request("GET / HTTP/1.1\r\nHost: x\r\n\r", h), ParseStatus::NeedMore);
    EXPECT_EQ(p.parse_request("GET / HTTP/1.1\r\nHost: x\r\n\r\n", h), ParseStatus::Done);
}

TEST(HttpParser, SkipsLeadingEmptyLines) {
    const std::string raw = "\r\n\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n";
    RequestHead h;
    HeadParser p;
    ASSERT_EQ(p.parse_request(raw, h), ParseStatus::Done);
    EXPECT_EQ(p.head_size(), raw.size());
    EXPECT_EQ(h.method, "GET");
}

TEST(HttpParser, Http10WithoutHostIsAccepted) {
    RequestHead h;
    ASSERT_EQ(parse_req("GET / HTTP/1.0\r\n\r\n", h), ParseStatus::Done);
    EXPECT_EQ(h.version_minor, 0);
    EXPECT_FALSE(h.keep_alive());
}

TEST(HttpParser, RejectsMalformedRequests) {
    EXPECT_EQ(req_error("GET  / HTTP/1.1\r\nHost: x\r\n\r\n"), ParseError::BadRequestLine);
    EXPECT_EQ(req_error("GET / HTTP/1.1 extra\r\nHost: x\r\n\r\n"), ParseError::BadRequestLine);
    EXPECT_EQ(req_error("G(T / HTTP/1.1\r\nHost: x\r\n\r\n"), ParseError::BadRequestLine);
    EXPECT_EQ(req_error("GET /\x01 HTTP/1.1\r\nHost: x\r\n\r\n"), ParseError::BadRequestLine);
    EXPECT_EQ(req_error("GET / HTTX/1.1\r\nHost: x\r\n\r\n"), ParseError::BadRequestLine);
    EXPECT_EQ(req_error("GET / HTTP/2.0\r\nHost: x\r\n\r\n"), ParseError::UnsupportedVersion);
    EXPECT_EQ(req_error("GET / HTTP/1.2\r\nHost: x\r\n\r\n"), ParseError::UnsupportedVersion);
}

TEST(HttpParser, RejectsSmugglingProneHeaderSyntax) {
    // whitespace between field name and colon (RFC 9112 §5.1)
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\n"), ParseError::BadHeader);
    // obsolete line folding
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\r\nX-A: a\r\n b\r\n\r\n"), ParseError::BadHeader);
    // bare LF inside a header line
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\nX-A: b\r\n\r\n"), ParseError::BadHeader);
    // bare CR inside a value
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\r\nX-A: a\rb\r\n\r\n"), ParseError::BadHeader);
    // NUL byte in a value
    EXPECT_EQ(req_error(std::string("GET / HTTP/1.1\r\nHost: x\r\nX-A: a") + '\0' + "b\r\n\r\n"), ParseError::BadHeader);
    // missing colon / empty name
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\r\nNoColon\r\n\r\n"), ParseError::BadHeader);
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: x\r\n: v\r\n\r\n"), ParseError::BadHeader);
    // Host rules for HTTP/1.1
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\n\r\n"), ParseError::BadHeader);
    EXPECT_EQ(req_error("GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n"), ParseError::BadHeader);
}

TEST(HttpParser, EnforcesHeadLimits) {
    HeadParser p(HeadLimits{64, 100});
    RequestHead h;
    const std::string big = "GET / HTTP/1.1\r\nHost: x\r\nX-Big: " + std::string(100, 'a') + "\r\n\r\n";
    EXPECT_EQ(p.parse_request(big, h), ParseStatus::Error);
    EXPECT_EQ(p.error(), ParseError::HeadersTooLarge);

    // Also detected before the terminator arrives.
    HeadParser p2(HeadLimits{64, 100});
    EXPECT_EQ(p2.parse_request("GET / HTTP/1.1\r\nX: " + std::string(100, 'b'), h), ParseStatus::Error);
    EXPECT_EQ(p2.error(), ParseError::HeadersTooLarge);

    HeadParser p3(HeadLimits{16 * 1024, 3});
    EXPECT_EQ(p3.parse_request("GET / HTTP/1.1\r\nHost: x\r\nA: 1\r\nB: 2\r\nC: 3\r\n\r\n", h), ParseStatus::Error);
    EXPECT_EQ(p3.error(), ParseError::TooManyHeaders);
}

TEST(HttpParser, ParsesResponses) {
    HeadParser p;
    ResponseHead r;
    ASSERT_EQ(p.parse_response("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n", r), ParseStatus::Done);
    EXPECT_EQ(r.status, 404);
    EXPECT_EQ(r.reason, "Not Found");

    HeadParser p2;
    ASSERT_EQ(p2.parse_response("HTTP/1.1 204\r\n\r\n", r), ParseStatus::Done);  // empty reason tolerated
    EXPECT_EQ(r.status, 204);
    EXPECT_EQ(r.reason, "");

    for (const char* bad : {"HTTP/1.1 2000 OK\r\n\r\n", "HTTP/1.1 20x OK\r\n\r\n", "HTTP/1.1 099 Low\r\n\r\n",
                            "HTTP/1.1 200OK\r\n\r\n", "HTTZ/1.1 200 OK\r\n\r\n"}) {
        HeadParser bp;
        EXPECT_EQ(bp.parse_response(bad, r), ParseStatus::Error) << bad;
    }
}

TEST(HttpParser, KeepAliveSemantics) {
    RequestHead h;
    ASSERT_EQ(parse_req("GET / HTTP/1.1\r\nHost: x\r\n\r\n", h), ParseStatus::Done);
    EXPECT_TRUE(h.keep_alive());
    ASSERT_EQ(parse_req("GET / HTTP/1.1\r\nHost: x\r\nConnection: foo, Close\r\n\r\n", h), ParseStatus::Done);
    EXPECT_FALSE(h.keep_alive());
    ASSERT_EQ(parse_req("GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", h), ParseStatus::Done);
    EXPECT_TRUE(h.keep_alive());
}

TEST(HttpParser, StripsHopByHopButProtectsFramingHeaders) {
    RequestHead h;
    ASSERT_EQ(parse_req("GET / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive, X-Secret, Content-Length\r\n"
                        "Keep-Alive: timeout=5\r\nX-Secret: s\r\nTE: trailers\r\nUpgrade: h2c\r\n"
                        "Content-Length: 0\r\nX-Keep: k\r\n\r\n",
                        h),
              ParseStatus::Done);
    h.strip_hop_by_hop();
    EXPECT_FALSE(h.find("connection"));
    EXPECT_FALSE(h.find("keep-alive"));
    EXPECT_FALSE(h.find("x-secret"));
    EXPECT_FALSE(h.find("te"));
    EXPECT_FALSE(h.find("upgrade"));
    EXPECT_TRUE(h.find("content-length")) << "Connection must not be able to strip framing headers";
    EXPECT_TRUE(h.find("host"));
    EXPECT_TRUE(h.find("x-keep"));
}

TEST(HttpParser, SerializeRoundTrips) {
    RequestHead h;
    ASSERT_EQ(parse_req("PUT /x HTTP/1.1\r\nHost: a\r\nX-Y: z\r\n\r\n", h), ParseStatus::Done);
    std::string out;
    serialize(h, out);
    EXPECT_EQ(out, "PUT /x HTTP/1.1\r\nHost: a\r\nX-Y: z\r\n\r\n");

    ResponseHead r;
    r.status = 503;
    r.reason = "Service Unavailable";
    r.headers.push_back({"Retry-After", "1"});
    out.clear();
    serialize(r, out);
    EXPECT_EQ(out, "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\n\r\n");
}

// ---------------------------------------------------------------- framing

TEST(HttpFraming, RequestBodyFramingRules) {
    BodyFraming f;
    EXPECT_EQ(framing_of("GET / HTTP/1.1\r\nHost: x\r\n\r\n", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::None);

    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 42\r\n\r\n", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::ContentLength);
    EXPECT_EQ(f.length, 42U);

    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::None);

    // identical duplicates (list form or repeated) are allowed
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 7, 7\r\n\r\n", f), ParseError::None);
    EXPECT_EQ(f.length, 7U);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 7\r\nContent-Length: 7\r\n\r\n", f),
              ParseError::None);

    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::Chunked);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::Chunked);
}

TEST(HttpFraming, RejectsAmbiguousRequestFraming) {
    BodyFraming f;
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n", f),
              ParseError::ConflictingFraming);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n", f),
              ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5, 6\r\n\r\n", f),
              ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: -1\r\n\r\n", f), ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\n", f), ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0x10\r\n\r\n", f),
              ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999\r\n\r\n", f),
              ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nContent-Length:\r\n\r\n", f), ParseError::BadContentLength);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n", f),
              ParseError::UnsupportedTransferEncoding);
    EXPECT_EQ(framing_of("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, chunked\r\n\r\n", f),
              ParseError::UnsupportedTransferEncoding);
    EXPECT_EQ(framing_of("POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", f),
              ParseError::UnsupportedTransferEncoding);
}

TEST(HttpFraming, ResponseBodyFramingRules) {
    auto resp = [](std::string_view text) {
        ResponseHead r;
        HeadParser p;
        EXPECT_EQ(p.parse_response(text, r), ParseStatus::Done);
        return r;
    };
    BodyFraming f;
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n"), "HEAD", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::None);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 204 No Content\r\nContent-Length: 10\r\n\r\n"), "GET", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::None);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 304 Not Modified\r\n\r\n"), "GET", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::None);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n"), "GET", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::ContentLength);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"), "GET", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::Chunked);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 200 OK\r\n\r\n"), "GET", f), ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::UntilClose);
    EXPECT_EQ(response_body_framing(resp("HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n"), "GET", f),
              ParseError::None);
    EXPECT_EQ(f.kind, BodyKind::UntilClose);
    EXPECT_EQ(response_body_framing(
                  resp("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n"), "GET", f),
              ParseError::ConflictingFraming);
}

// ------------------------------------------------------------- BodyFramer

TEST(BodyFramer, ContentLengthAcrossSlicesLeavesPipelinedBytes) {
    BodyFramer f(BodyFraming{BodyKind::ContentLength, 10});
    EXPECT_EQ(f.consume("hello"), 5U);
    EXPECT_FALSE(f.done());
    EXPECT_EQ(f.consume("worldGET / HTTP/1.1"), 5U);  // rest belongs to the next message
    EXPECT_TRUE(f.done());
    EXPECT_EQ(f.bytes_consumed(), 10U);
    EXPECT_EQ(f.consume("more"), 0U);
}

TEST(BodyFramer, NoneIsImmediatelyDone) {
    BodyFramer f(BodyFraming{BodyKind::None, 0});
    EXPECT_TRUE(f.done());
    EXPECT_EQ(f.consume("abc"), 0U);
}

TEST(BodyFramer, UntilCloseCompletesOnEof) {
    BodyFramer f(BodyFraming{BodyKind::UntilClose, 0});
    EXPECT_EQ(f.consume("abc"), 3U);
    EXPECT_FALSE(f.done());
    f.on_eof();
    EXPECT_TRUE(f.done());

    BodyFramer cl(BodyFraming{BodyKind::ContentLength, 10});
    EXPECT_EQ(cl.consume("abc"), 3U);
    cl.on_eof();
    EXPECT_TRUE(cl.failed()) << "truncated Content-Length body must fail";
}

TEST(BodyFramer, ChunkedWithExtensionsAndTrailers) {
    const std::string body = "4;name=value\r\nWiki\r\n5\r\npedia\r\nE\r\n in\r\n\r\nchunks.\r\n0\r\nX-Trailer: t\r\n\r\n";
    const std::string next = "GET /next HTTP/1.1\r\n";
    BodyFramer f(BodyFraming{BodyKind::Chunked, 0});
    EXPECT_EQ(f.consume(body + next), body.size());
    EXPECT_TRUE(f.done());
    EXPECT_FALSE(f.failed());
}

TEST(BodyFramer, ChunkedByteByByte) {
    const std::string body = "a\r\n0123456789\r\n1F\r\n0123456789012345678901234567890\r\n0\r\n\r\n";
    BodyFramer f(BodyFraming{BodyKind::Chunked, 0});
    std::size_t total = 0;
    for (char c : body) {
        ASSERT_FALSE(f.done());
        total += f.consume(std::string_view(&c, 1));
        ASSERT_FALSE(f.failed());
    }
    EXPECT_TRUE(f.done());
    EXPECT_EQ(total, body.size());
}

TEST(BodyFramer, RejectsMalformedChunked) {
    for (const std::string& bad : {
             std::string("zz\r\n"),                       // not hex
             std::string("\r\n"),                         // empty size
             std::string("3\r\nabcX\r\n"),                // missing CRLF after data
             std::string("3\nabc\r\n"),                   // bare LF after size
             std::string("1234567890abcdef0\r\n"),        // > 15 hex digits
             std::string("0\r\n Folded: x\r\n\r\n"),      // trailer line starting with whitespace
             std::string("3\r\nabc\r\n0\r\n\n"),          // bare LF final
         }) {
        BodyFramer f(BodyFraming{BodyKind::Chunked, 0});
        (void)f.consume(bad);
        EXPECT_TRUE(f.failed()) << bad;
    }
}

TEST(BodyFramer, ChunkedTrailerLimit) {
    BodyFramer f(BodyFraming{BodyKind::Chunked, 0}, /*max_trailer_bytes=*/16);
    (void)f.consume("0\r\nX-Long-Trailer: " + std::string(64, 'a') + "\r\n\r\n");
    EXPECT_TRUE(f.failed());
}
