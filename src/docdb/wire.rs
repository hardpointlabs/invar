//! The MongoDB wire protocol: message framing, parsing and encoding
//! (`mongo/papertrail/research/wire-protocol-messages.md`).
//!
//! Every message is a 16-byte header followed by an opcode-specific body. All
//! integers are little-endian. The opcodes a client sends us are:
//!
//! * `OP_MSG` (2013): every command from a modern driver.
//! * `OP_QUERY` (2004): only the first handshake command on a connection,
//!   sent before the driver knows the server's wire version.
//! * `OP_COMPRESSED` (2012): wraps either of the above, compressed with
//!   zstd (the one compressor we offer in the handshake) or the no-op
//!   compressor. Snappy and zlib are rejected.
//!
//! We answer `OP_MSG` with `OP_MSG` and `OP_QUERY` with `OP_REPLY` (1),
//! wrapped in `OP_COMPRESSED` with the request's compressor if the request
//! was. Every other opcode is a [`WireError::UnsupportedOpCode`].

use bson::Document;
use bytes::{Buf, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

/// Size of the common message header.
pub const HEADER_LEN: usize = 16;

/// The largest message we accept, and advertise as `maxMessageSizeBytes`.
pub const MAX_MESSAGE_SIZE: usize = 48_000_000;

/// The largest document we accept, and advertise as `maxBsonObjectSize`.
pub const MAX_BSON_OBJECT_SIZE: usize = 16 * 1024 * 1024;

/// Smallest valid BSON document: a length and a terminator.
const MIN_DOCUMENT_LEN: usize = 5;

/// Wire message opcodes.
pub mod op_code {
    pub const REPLY: i32 = 1;
    pub const UPDATE: i32 = 2001;
    pub const INSERT: i32 = 2002;
    pub const QUERY: i32 = 2004;
    pub const GET_MORE: i32 = 2005;
    pub const DELETE: i32 = 2006;
    pub const KILL_CURSORS: i32 = 2007;
    pub const COMPRESSED: i32 = 2012;
    pub const MSG: i32 = 2013;
}

/// `OP_MSG` flag bits.
pub mod msg_flags {
    /// A CRC-32C checksum follows the last section.
    pub const CHECKSUM_PRESENT: u32 = 1 << 0;
    /// The sender will not wait for a reply.
    pub const MORE_TO_COME: u32 = 1 << 1;
    /// The client accepts a stream of replies to this request.
    pub const EXHAUST_ALLOWED: u32 = 1 << 16;
    /// Every bit we understand. The rest are reserved and must be zero.
    pub const KNOWN: u32 = CHECKSUM_PRESENT | MORE_TO_COME | EXHAUST_ALLOWED;
}

/// The name zstd goes by in the handshake's `compression` lists.
pub const ZSTD: &str = "zstd";

/// An `OP_COMPRESSED` compressor we accept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compressor {
    Noop,
    Zstd,
}

impl Compressor {
    fn from_id(id: u8) -> Result<Self, WireError> {
        match id {
            0 => Ok(Compressor::Noop),
            3 => Ok(Compressor::Zstd),
            other => Err(WireError::UnsupportedCompressor(other)),
        }
    }

    fn id(self) -> u8 {
        match self {
            Compressor::Noop => 0,
            Compressor::Zstd => 3,
        }
    }
}

/// zstd's default compression level.
const ZSTD_LEVEL: i32 = 0;

/// A message the client sent that breaks the protocol. The connection can't
/// be trusted to be in sync after one of these, so it is closed.
#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("message length {0} is out of range")]
    BadLength(i32),
    #[error("unsupported opcode {0}")]
    UnsupportedOpCode(i32),
    #[error("unsupported compressor {0}")]
    UnsupportedCompressor(u8),
    #[error("malformed message: {0}")]
    Malformed(String),
    #[error("OP_MSG checksum mismatch")]
    ChecksumMismatch,
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

fn malformed(what: impl Into<String>) -> WireError {
    WireError::Malformed(what.into())
}

/// The common message header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub message_length: i32,
    pub request_id: i32,
    pub response_to: i32,
    pub op_code: i32,
}

impl Header {
    fn parse(src: &[u8]) -> Header {
        Header {
            message_length: i32_at(src, 0),
            request_id: i32_at(src, 4),
            response_to: i32_at(src, 8),
            op_code: i32_at(src, 12),
        }
    }
}

/// A named run of documents from an `OP_MSG` kind 1 section. The identifier
/// names the command field the documents belong to (`documents` for
/// `insert`, for example).
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentSequence {
    pub identifier: String,
    pub documents: Vec<Document>,
}

/// A parsed `OP_MSG`.
#[derive(Debug, Clone, PartialEq)]
pub struct OpMsg {
    pub flags: u32,
    /// The kind 0 section: the command document.
    pub body: Document,
    /// The kind 1 sections, in the order they appeared.
    pub sequences: Vec<DocumentSequence>,
}

impl OpMsg {
    /// The client sent this without waiting for a reply.
    pub fn more_to_come(&self) -> bool {
        self.flags & msg_flags::MORE_TO_COME != 0
    }
}

/// A parsed `OP_QUERY`.
#[derive(Debug, Clone, PartialEq)]
pub struct OpQuery {
    pub flags: i32,
    pub full_collection_name: String,
    pub number_to_skip: i32,
    pub number_to_return: i32,
    pub query: Document,
    pub return_fields_selector: Option<Document>,
}

/// The body of a client message.
#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Msg(OpMsg),
    Query(OpQuery),
}

/// A complete client message.
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    /// The header of the message itself; for a compressed one, of the
    /// message it wrapped.
    pub header: Header,
    pub body: Body,
    /// The compressor, if the message came in `OP_COMPRESSED`.
    pub compressor: Option<Compressor>,
}

/// The opcode of a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyKind {
    /// An `OP_MSG` with one kind 0 section and no flags.
    Msg,
    /// An `OP_REPLY` carrying one document, answering an `OP_QUERY`.
    Reply,
}

/// A reply to send back.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub kind: ReplyKind,
    pub request_id: i32,
    pub response_to: i32,
    pub doc: Document,
    /// Sent in `OP_COMPRESSED` with this compressor if set.
    pub compressor: Option<Compressor>,
}

/// Parses one complete message: `src` is exactly `message_length` bytes.
pub fn parse_message(src: &[u8]) -> Result<Message, WireError> {
    if src.len() < HEADER_LEN {
        return Err(malformed("shorter than a header"));
    }
    let header = Header::parse(src);
    if usize::try_from(header.message_length).ok() != Some(src.len()) {
        return Err(WireError::BadLength(header.message_length));
    }
    let body = match header.op_code {
        op_code::MSG => Body::Msg(parse_op_msg(src)?),
        op_code::QUERY => Body::Query(parse_op_query(&src[HEADER_LEN..])?),
        op_code::COMPRESSED => return parse_op_compressed(header, &src[HEADER_LEN..]),
        other => return Err(WireError::UnsupportedOpCode(other)),
    };
    Ok(Message {
        header,
        body,
        compressor: None,
    })
}

/// `OP_MSG`: `flagBits`, then sections, then an optional checksum. The
/// checksum covers every byte of the message before it, header included, so
/// this takes the whole message.
fn parse_op_msg(msg: &[u8]) -> Result<OpMsg, WireError> {
    let mut rest = &msg[HEADER_LEN..];
    if rest.len() < 4 {
        return Err(malformed("OP_MSG has no flags"));
    }
    let flags = rest.get_u32_le();
    if flags & !msg_flags::KNOWN != 0 {
        return Err(malformed(format!(
            "OP_MSG has reserved flag bits set: {flags:#x}"
        )));
    }
    if flags & msg_flags::CHECKSUM_PRESENT != 0 {
        if rest.len() < 4 {
            return Err(malformed("OP_MSG checksum missing"));
        }
        let (sections, checksum) = rest.split_at(rest.len() - 4);
        let expected = u32::from_le_bytes(checksum.try_into().expect("4 bytes"));
        if crc32c(&msg[..msg.len() - 4]) != expected {
            return Err(WireError::ChecksumMismatch);
        }
        rest = sections;
    }

    let mut body = None;
    let mut sequences = Vec::new();
    while !rest.is_empty() {
        let kind = rest.get_u8();
        match kind {
            0 => {
                if body.is_some() {
                    return Err(malformed("OP_MSG has more than one body section"));
                }
                body = Some(take_document(&mut rest)?);
            }
            1 => sequences.push(take_document_sequence(&mut rest)?),
            other => return Err(malformed(format!("unknown OP_MSG section kind {other}"))),
        }
    }
    let body = body.ok_or_else(|| malformed("OP_MSG has no body section"))?;
    Ok(OpMsg {
        flags,
        body,
        sequences,
    })
}

/// A kind 1 section: `size` (counting itself), an identifier, then documents
/// filling the rest of `size`.
fn take_document_sequence(rest: &mut &[u8]) -> Result<DocumentSequence, WireError> {
    if rest.len() < 4 {
        return Err(malformed("document sequence has no size"));
    }
    let size = i32_at(rest, 0);
    let size = usize::try_from(size)
        .ok()
        .filter(|s| *s >= 4 && *s <= rest.len())
        .ok_or_else(|| malformed(format!("document sequence size {size} is out of range")))?;
    let mut section = &rest[4..size];
    *rest = &rest[size..];
    let identifier = take_cstring(&mut section)?;
    let mut documents = Vec::new();
    while !section.is_empty() {
        documents.push(take_document(&mut section)?);
    }
    Ok(DocumentSequence {
        identifier,
        documents,
    })
}

/// `OP_QUERY`: flags, `fullCollectionName`, `numberToSkip`,
/// `numberToReturn`, the query, then an optional field selector.
fn parse_op_query(mut rest: &[u8]) -> Result<OpQuery, WireError> {
    if rest.len() < 4 {
        return Err(malformed("OP_QUERY has no flags"));
    }
    let flags = rest.get_i32_le();
    let full_collection_name = take_cstring(&mut rest)?;
    if rest.len() < 8 {
        return Err(malformed("OP_QUERY is truncated"));
    }
    let number_to_skip = rest.get_i32_le();
    let number_to_return = rest.get_i32_le();
    let query = take_document(&mut rest)?;
    let return_fields_selector = if rest.is_empty() {
        None
    } else {
        Some(take_document(&mut rest)?)
    };
    if !rest.is_empty() {
        return Err(malformed("OP_QUERY has trailing bytes"));
    }
    Ok(OpQuery {
        flags,
        full_collection_name,
        number_to_skip,
        number_to_return,
        query,
        return_fields_selector,
    })
}

/// `OP_COMPRESSED`: `originalOpcode`, `uncompressedSize`, `compressorId`,
/// then the compressed body of the original message (everything after its
/// header). Rebuilds the original message and parses that, so a checksum in
/// a wrapped `OP_MSG` is checked against the bytes it was computed over.
fn parse_op_compressed(header: Header, mut rest: &[u8]) -> Result<Message, WireError> {
    if rest.len() < 9 {
        return Err(malformed("OP_COMPRESSED is truncated"));
    }
    let original_op_code = rest.get_i32_le();
    let uncompressed_size = rest.get_i32_le();
    let compressor = Compressor::from_id(rest.get_u8())?;
    if original_op_code == op_code::COMPRESSED {
        return Err(malformed("OP_COMPRESSED wraps OP_COMPRESSED"));
    }
    // Checked before decompressing, so a small message can't make us
    // allocate more than the largest message we'd accept uncompressed.
    let size = usize::try_from(uncompressed_size)
        .ok()
        .filter(|size| HEADER_LEN + size <= MAX_MESSAGE_SIZE)
        .ok_or(WireError::BadLength(uncompressed_size))?;
    let body = match compressor {
        Compressor::Noop => rest.to_vec(),
        Compressor::Zstd => {
            zstd::bulk::decompress(rest, size).map_err(|e| malformed(format!("zstd: {e}")))?
        }
    };
    if body.len() != size {
        return Err(malformed("OP_COMPRESSED size does not match its payload"));
    }
    let total = HEADER_LEN + size;
    let mut original = Vec::with_capacity(total);
    original.extend_from_slice(&(total as i32).to_le_bytes());
    original.extend_from_slice(&header.request_id.to_le_bytes());
    original.extend_from_slice(&header.response_to.to_le_bytes());
    original.extend_from_slice(&original_op_code.to_le_bytes());
    original.extend_from_slice(&body);
    let mut message = parse_message(&original)?;
    message.compressor = Some(compressor);
    Ok(message)
}

/// Takes one BSON document off the front of `rest`. The document's declared
/// length must fit in `rest`, and the bytes it declares must be exactly one
/// valid document.
fn take_document(rest: &mut &[u8]) -> Result<Document, WireError> {
    if rest.len() < 4 {
        return Err(malformed("truncated document"));
    }
    let declared = i32_at(rest, 0);
    let len = usize::try_from(declared)
        .ok()
        .filter(|l| *l >= MIN_DOCUMENT_LEN && *l <= rest.len())
        .ok_or_else(|| malformed(format!("document length {declared} is out of range")))?;
    if len > MAX_BSON_OBJECT_SIZE {
        return Err(malformed(format!("document of {len} bytes is too large")));
    }
    let doc = Document::from_reader(&rest[..len]).map_err(|e| malformed(e.to_string()))?;
    *rest = &rest[len..];
    Ok(doc)
}

/// Takes a NUL-terminated UTF-8 string off the front of `rest`.
fn take_cstring(rest: &mut &[u8]) -> Result<String, WireError> {
    let nul = rest
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| malformed("unterminated string"))?;
    let s = std::str::from_utf8(&rest[..nul])
        .map_err(|_| malformed("string is not UTF-8"))?
        .to_string();
    *rest = &rest[nul + 1..];
    Ok(s)
}

fn i32_at(src: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(src[at..at + 4].try_into().expect("4 bytes"))
}

/// Encodes a reply.
pub fn encode_reply(reply: &Reply, dst: &mut Vec<u8>) -> std::io::Result<()> {
    let op_code = match reply.kind {
        ReplyKind::Msg => op_code::MSG,
        ReplyKind::Reply => op_code::REPLY,
    };
    let mut body = Vec::new();
    match reply.kind {
        ReplyKind::Msg => {
            body.extend_from_slice(&0u32.to_le_bytes()); // flagBits
            body.push(0); // kind 0 section
        }
        ReplyKind::Reply => {
            body.extend_from_slice(&0i32.to_le_bytes()); // responseFlags
            body.extend_from_slice(&0i64.to_le_bytes()); // cursorID
            body.extend_from_slice(&0i32.to_le_bytes()); // startingFrom
            body.extend_from_slice(&1i32.to_le_bytes()); // numberReturned
        }
    }
    reply
        .doc
        .to_writer(&mut body)
        .map_err(std::io::Error::other)?;

    let (op_code, body) = match reply.compressor {
        None => (op_code, body),
        Some(compressor) => {
            let compressed = match compressor {
                Compressor::Noop => body.clone(),
                Compressor::Zstd => zstd::bulk::compress(&body, ZSTD_LEVEL)?,
            };
            let uncompressed_size =
                i32::try_from(body.len()).map_err(|_| std::io::Error::other("reply too large"))?;
            let mut wrapped = Vec::with_capacity(9 + compressed.len());
            wrapped.extend_from_slice(&op_code.to_le_bytes()); // originalOpcode
            wrapped.extend_from_slice(&uncompressed_size.to_le_bytes());
            wrapped.push(compressor.id());
            wrapped.extend_from_slice(&compressed);
            (op_code::COMPRESSED, wrapped)
        }
    };
    let len = i32::try_from(HEADER_LEN + body.len())
        .map_err(|_| std::io::Error::other("reply too large"))?;
    dst.extend_from_slice(&len.to_le_bytes());
    dst.extend_from_slice(&reply.request_id.to_le_bytes());
    dst.extend_from_slice(&reply.response_to.to_le_bytes());
    dst.extend_from_slice(&op_code.to_le_bytes());
    dst.extend_from_slice(&body);
    Ok(())
}

/// Frames the byte stream into [`Message`]s and encodes [`Reply`]s.
#[derive(Debug, Default)]
pub struct WireCodec;

impl Decoder for WireCodec {
    type Item = Message;
    type Error = WireError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Message>, WireError> {
        if src.len() < 4 {
            return Ok(None);
        }
        let declared = i32_at(src, 0);
        let len = usize::try_from(declared)
            .ok()
            .filter(|l| (HEADER_LEN..=MAX_MESSAGE_SIZE).contains(l))
            .ok_or(WireError::BadLength(declared))?;
        if src.len() < len {
            src.reserve(len - src.len());
            return Ok(None);
        }
        let frame = src.split_to(len);
        parse_message(&frame).map(Some)
    }
}

impl Encoder<Reply> for WireCodec {
    type Error = WireError;

    fn encode(&mut self, reply: Reply, dst: &mut BytesMut) -> Result<(), WireError> {
        let mut out = Vec::new();
        encode_reply(&reply, &mut out)?;
        dst.extend_from_slice(&out);
        Ok(())
    }
}

/// CRC-32C (Castagnoli), the `OP_MSG` checksum.
pub fn crc32c(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0x82F6_3B78
                } else {
                    crc >> 1
                };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    let mut crc = !0u32;
    for &b in data {
        crc = TABLE[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn doc_bytes(doc: &Document) -> Vec<u8> {
        let mut out = Vec::new();
        doc.to_writer(&mut out).unwrap();
        out
    }

    /// Builds a message: header with a placeholder length, then `body`.
    fn message(request_id: i32, op: i32, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&((HEADER_LEN + body.len()) as i32).to_le_bytes());
        out.extend_from_slice(&request_id.to_le_bytes());
        out.extend_from_slice(&0i32.to_le_bytes());
        out.extend_from_slice(&op.to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn op_msg_body(flags: u32, sections: &[u8]) -> Vec<u8> {
        let mut out = flags.to_le_bytes().to_vec();
        out.extend_from_slice(sections);
        out
    }

    fn kind0(doc: &Document) -> Vec<u8> {
        let mut out = vec![0u8];
        out.extend(doc_bytes(doc));
        out
    }

    fn kind1(identifier: &str, docs: &[Document]) -> Vec<u8> {
        let mut payload = identifier.as_bytes().to_vec();
        payload.push(0);
        for d in docs {
            payload.extend(doc_bytes(d));
        }
        let mut out = vec![1u8];
        out.extend_from_slice(&((payload.len() + 4) as i32).to_le_bytes());
        out.extend(payload);
        out
    }

    #[test]
    fn crc32c_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn parses_the_minimal_op_msg() {
        // 16 header + 4 flags + 1 kind + 5 empty document = 26 bytes.
        let wire = message(7, op_code::MSG, &op_msg_body(0, &kind0(&doc! {})));
        assert_eq!(wire.len(), 26);
        let msg = parse_message(&wire).unwrap();
        assert_eq!(msg.header.request_id, 7);
        assert_eq!(msg.header.op_code, op_code::MSG);
        assert_eq!(msg.compressor, None);
        assert_eq!(
            msg.body,
            Body::Msg(OpMsg {
                flags: 0,
                body: doc! {},
                sequences: vec![]
            })
        );
    }

    #[test]
    fn parses_body_and_document_sequences() {
        let mut sections = kind1("documents", &[doc! {"a": 1}, doc! {"a": 2}]);
        sections.extend(kind0(&doc! {"insert": "c", "$db": "test"}));
        sections.extend(kind1("empty", &[]));
        let wire = message(1, op_code::MSG, &op_msg_body(0, &sections));
        let Body::Msg(msg) = parse_message(&wire).unwrap().body else {
            panic!("not OP_MSG")
        };
        assert_eq!(msg.body, doc! {"insert": "c", "$db": "test"});
        assert_eq!(
            msg.sequences,
            vec![
                DocumentSequence {
                    identifier: "documents".into(),
                    documents: vec![doc! {"a": 1}, doc! {"a": 2}],
                },
                DocumentSequence {
                    identifier: "empty".into(),
                    documents: vec![],
                },
            ]
        );
    }

    #[test]
    fn document_sequence_test_vector() {
        // From the papertrail: size=17, "id", two empty documents.
        let section = [0x11, 0, 0, 0, b'i', b'd', 0, 5, 0, 0, 0, 0, 5, 0, 0, 0, 0];
        let mut rest = &section[..];
        let seq = take_document_sequence(&mut rest).unwrap();
        assert_eq!(seq.identifier, "id");
        assert_eq!(seq.documents, vec![doc! {}, doc! {}]);
        assert!(rest.is_empty());
    }

    #[test]
    fn verifies_checksums() {
        let mut wire = message(
            1,
            op_code::MSG,
            &op_msg_body(msg_flags::CHECKSUM_PRESENT, &kind0(&doc! {"ping": 1})),
        );
        let len = wire.len() + 4;
        wire[..4].copy_from_slice(&(len as i32).to_le_bytes());
        let sum = crc32c(&wire);
        wire.extend_from_slice(&sum.to_le_bytes());
        let Body::Msg(msg) = parse_message(&wire).unwrap().body else {
            panic!("not OP_MSG")
        };
        assert_eq!(msg.body, doc! {"ping": 1});

        let last = wire.len() - 1;
        wire[last] ^= 0xFF;
        assert!(matches!(
            parse_message(&wire),
            Err(WireError::ChecksumMismatch)
        ));
    }

    #[test]
    fn more_to_come() {
        let wire = message(
            1,
            op_code::MSG,
            &op_msg_body(msg_flags::MORE_TO_COME, &kind0(&doc! {"ping": 1})),
        );
        let Body::Msg(msg) = parse_message(&wire).unwrap().body else {
            panic!("not OP_MSG")
        };
        assert!(msg.more_to_come());
    }

    #[test]
    fn rejects_malformed_op_msgs() {
        let ping = kind0(&doc! {"ping": 1});
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("no sections", op_msg_body(0, &[])),
            ("reserved flag", op_msg_body(1 << 5, &ping)),
            (
                "two bodies",
                op_msg_body(0, &[ping.clone(), ping.clone()].concat()),
            ),
            (
                "unknown kind",
                op_msg_body(0, &[&[2u8][..], &ping[1..]].concat()),
            ),
            ("truncated body", op_msg_body(0, &ping[..ping.len() - 1])),
            (
                "only a sequence",
                op_msg_body(0, &kind1("documents", &[doc! {}])),
            ),
            (
                "checksum flag, no checksum",
                op_msg_body(msg_flags::CHECKSUM_PRESENT, &[]),
            ),
        ];
        for (name, body) in cases {
            assert!(
                parse_message(&message(1, op_code::MSG, &body)).is_err(),
                "{name} was accepted"
            );
        }
    }

    #[test]
    fn rejects_bad_document_lengths() {
        // A document claiming more bytes than the section has.
        let mut body = kind0(&doc! {"ping": 1});
        body[1] = 0x7F;
        assert!(parse_message(&message(1, op_code::MSG, &op_msg_body(0, &body))).is_err());
        // A document sequence whose size overruns the message.
        let mut seq = kind1("documents", &[doc! {}]);
        seq[1] = 0x7F;
        let mut sections = kind0(&doc! {"insert": "c"});
        sections.extend(seq);
        assert!(parse_message(&message(1, op_code::MSG, &op_msg_body(0, &sections))).is_err());
    }

    fn op_query_body(ns: &str, query: &Document) -> Vec<u8> {
        let mut out = 0i32.to_le_bytes().to_vec();
        out.extend_from_slice(ns.as_bytes());
        out.push(0);
        out.extend_from_slice(&0i32.to_le_bytes());
        out.extend_from_slice(&(-1i32).to_le_bytes());
        out.extend(doc_bytes(query));
        out
    }

    #[test]
    fn parses_the_legacy_handshake_query() {
        let hello = doc! {"isMaster": 1, "helloOk": true, "compression": []};
        let wire = message(3, op_code::QUERY, &op_query_body("admin.$cmd", &hello));
        let msg = parse_message(&wire).unwrap();
        assert_eq!(
            msg.body,
            Body::Query(OpQuery {
                flags: 0,
                full_collection_name: "admin.$cmd".into(),
                number_to_skip: 0,
                number_to_return: -1,
                query: hello,
                return_fields_selector: None,
            })
        );
    }

    #[test]
    fn rejects_op_query_trailing_bytes() {
        let mut body = op_query_body("admin.$cmd", &doc! {"isMaster": 1});
        body.extend(doc_bytes(&doc! {}));
        body.push(0);
        assert!(parse_message(&message(1, op_code::QUERY, &body)).is_err());
    }

    #[test]
    fn unwraps_noop_compression() {
        let inner = op_msg_body(0, &kind0(&doc! {"ping": 1}));
        let mut body = op_code::MSG.to_le_bytes().to_vec();
        body.extend_from_slice(&(inner.len() as i32).to_le_bytes());
        body.push(0); // no-op compressor
        body.extend_from_slice(&inner);
        let msg = parse_message(&message(9, op_code::COMPRESSED, &body)).unwrap();
        assert_eq!(msg.compressor, Some(Compressor::Noop));
        assert_eq!(msg.header.op_code, op_code::MSG);
        assert_eq!(msg.header.request_id, 9);
        let Body::Msg(op) = msg.body else {
            panic!("not OP_MSG")
        };
        assert_eq!(op.body, doc! {"ping": 1});

        for (id, name) in [(1u8, "snappy"), (2, "zlib")] {
            body[8] = id;
            assert!(
                matches!(
                    parse_message(&message(9, op_code::COMPRESSED, &body)),
                    Err(WireError::UnsupportedCompressor(i)) if i == id
                ),
                "{name} accepted"
            );
        }
    }

    fn zstd_wrapped(request_id: i32, original_op: i32, inner: &[u8]) -> Vec<u8> {
        let mut body = original_op.to_le_bytes().to_vec();
        body.extend_from_slice(&(inner.len() as i32).to_le_bytes());
        body.push(3);
        body.extend(zstd::bulk::compress(inner, 0).unwrap());
        message(request_id, op_code::COMPRESSED, &body)
    }

    #[test]
    fn unwraps_zstd_compression() {
        let cmd = doc! {"insert": "c", "$db": "test", "pad": "x".repeat(10_000)};
        let mut sections = kind0(&cmd);
        sections.extend(kind1("documents", &[doc! {"a": 1}]));
        let inner = op_msg_body(0, &sections);
        let wire = zstd_wrapped(4, op_code::MSG, &inner);
        assert!(wire.len() < inner.len(), "compressed");
        let msg = parse_message(&wire).unwrap();
        assert_eq!(msg.compressor, Some(Compressor::Zstd));
        assert_eq!(msg.header.request_id, 4);
        let Body::Msg(op) = msg.body else {
            panic!("not OP_MSG")
        };
        assert_eq!(op.body, cmd);
        assert_eq!(op.sequences[0].documents, vec![doc! {"a": 1}]);
    }

    #[test]
    fn rejects_bad_zstd_payloads() {
        let inner = op_msg_body(0, &kind0(&doc! {"ping": 1}));
        // Declared size smaller or larger than the real one.
        for delta in [-1i32, 1] {
            let mut wire = zstd_wrapped(1, op_code::MSG, &inner);
            let declared = inner.len() as i32 + delta;
            wire[20..24].copy_from_slice(&declared.to_le_bytes());
            assert!(parse_message(&wire).is_err(), "size off by {delta}");
        }
        // Not zstd data.
        let mut garbage = op_code::MSG.to_le_bytes().to_vec();
        garbage.extend_from_slice(&(inner.len() as i32).to_le_bytes());
        garbage.push(3);
        garbage.extend_from_slice(&[0xAB; 32]);
        assert!(parse_message(&message(1, op_code::COMPRESSED, &garbage)).is_err());
        // A size beyond the message limit is refused before decompressing.
        let mut huge = zstd_wrapped(1, op_code::MSG, &inner);
        huge[20..24].copy_from_slice(&(MAX_MESSAGE_SIZE as i32).to_le_bytes());
        assert!(matches!(parse_message(&huge), Err(WireError::BadLength(_))));
    }

    #[test]
    fn compressed_replies_round_trip() {
        for kind in [ReplyKind::Msg, ReplyKind::Reply] {
            let doc = doc! {"ok": 1, "pad": "y".repeat(5_000)};
            let mut plain = Vec::new();
            let reply = Reply {
                kind,
                request_id: 8,
                response_to: 7,
                doc,
                compressor: None,
            };
            encode_reply(&reply, &mut plain).unwrap();
            let mut compressed = Vec::new();
            encode_reply(
                &Reply {
                    compressor: Some(Compressor::Zstd),
                    ..reply
                },
                &mut compressed,
            )
            .unwrap();
            let header = Header::parse(&compressed);
            assert_eq!(header.op_code, op_code::COMPRESSED);
            assert_eq!(header.message_length as usize, compressed.len());
            assert_eq!((header.request_id, header.response_to), (8, 7));
            assert!(compressed.len() < plain.len());
            let original_op = i32_at(&compressed, 16);
            let size = i32_at(&compressed, 20) as usize;
            assert_eq!(compressed[24], 3);
            assert_eq!(original_op, Header::parse(&plain).op_code);
            assert_eq!(size, plain.len() - HEADER_LEN);
            let body = zstd::bulk::decompress(&compressed[25..], size).unwrap();
            assert_eq!(body, plain[HEADER_LEN..]);
        }
    }

    #[test]
    fn rejects_legacy_opcodes() {
        for op in [
            op_code::REPLY,
            op_code::UPDATE,
            op_code::INSERT,
            op_code::GET_MORE,
            op_code::DELETE,
            op_code::KILL_CURSORS,
        ] {
            assert!(matches!(
                parse_message(&message(1, op, &[0; 8])),
                Err(WireError::UnsupportedOpCode(o)) if o == op
            ));
        }
    }

    #[test]
    fn codec_frames_split_and_pipelined_messages() {
        let a = message(1, op_code::MSG, &op_msg_body(0, &kind0(&doc! {"ping": 1})));
        let b = message(2, op_code::MSG, &op_msg_body(0, &kind0(&doc! {"ping": 2})));
        let mut codec = WireCodec;
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&a[..3]);
        assert!(codec.decode(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&a[3..20]);
        assert!(codec.decode(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&a[20..]);
        buf.extend_from_slice(&b);
        assert_eq!(
            codec.decode(&mut buf).unwrap().unwrap().header.request_id,
            1
        );
        assert_eq!(
            codec.decode(&mut buf).unwrap().unwrap().header.request_id,
            2
        );
        assert!(codec.decode(&mut buf).unwrap().is_none());
        assert!(buf.is_empty());
    }

    #[test]
    fn codec_rejects_out_of_range_lengths() {
        for len in [-1i32, 0, 15, (MAX_MESSAGE_SIZE + 1) as i32] {
            let mut buf = BytesMut::from(&len.to_le_bytes()[..]);
            assert!(
                matches!(WireCodec.decode(&mut buf), Err(WireError::BadLength(l)) if l == len),
                "length {len} accepted"
            );
        }
    }

    #[test]
    fn encodes_op_msg_replies() {
        let doc = doc! {"ok": 1};
        let mut out = Vec::new();
        encode_reply(
            &Reply {
                kind: ReplyKind::Msg,
                request_id: 5,
                response_to: 4,
                doc: doc.clone(),
                compressor: None,
            },
            &mut out,
        )
        .unwrap();
        let mut expected = message(5, op_code::MSG, &op_msg_body(0, &kind0(&doc)));
        expected[8..12].copy_from_slice(&4i32.to_le_bytes());
        assert_eq!(out, expected);
    }

    #[test]
    fn encodes_op_reply() {
        let doc = doc! {"ok": 1};
        let mut out = Vec::new();
        encode_reply(
            &Reply {
                kind: ReplyKind::Reply,
                request_id: 10,
                response_to: 9,
                doc: doc.clone(),
                compressor: None,
            },
            &mut out,
        )
        .unwrap();
        let header = Header::parse(&out);
        assert_eq!(
            header,
            Header {
                message_length: out.len() as i32,
                request_id: 10,
                response_to: 9,
                op_code: op_code::REPLY,
            }
        );
        // responseFlags, cursorID, startingFrom, numberReturned.
        assert_eq!(
            &out[16..36],
            &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0]
        );
        assert_eq!(&out[36..], &doc_bytes(&doc)[..]);
    }
}
