use log;
use regex::bytes::Regex;
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use thiserror::Error;

use memchr::memchr3;

/// Maximum bytes buffered for one SCPI response frame.
///
/// Large binary replies should use the HTTP file resources where available.
/// The direct connection still permits frames large enough for normal
/// InstrumentServer XML and image replies.
pub const MAX_SCPI_FRAME_BYTES: usize = 64 * 1024 * 1024;

const MAX_XML_NESTING: usize = 256;

/// An open tag is force-closed when no data has arrived for this long.
const TAG_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// An open tag is force-closed after this long even while data is arriving,
/// so that a stray unclosed tag in other output cannot hold the stream.
const TAG_MAX_OPEN: Duration = Duration::from_secs(600);

fn next_delimiter(bytes: &[u8]) -> Option<usize> {
    memchr3(b'<', b'\n', b'>', bytes)
}

// Tag names are as in the instrument's own parser and client (`\w[\w.]*`).
// Attributes must be XML `name="value"` pairs, so that Python object reprs in
// unquoted messages, such as `<built-in method release of thread.lock object
// at 0x1651b258>`, are content rather than open tags. `/>` never enters the
// framing stack. Tags do not span lines.
static TAG_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^<(/?)([A-Za-z0-9_][A-Za-z0-9_.]*)(?:[ \t]+[A-Za-z_:][A-Za-z0-9_.:-]*[ \t]*=[ \t]*(?:"[^"<>\n]*"|'[^'<>\n]*'))*[ \t]*(/?>)"#,
    )
    .expect("Invalid TAG_REGEX pattern")
});

/// A tag that may be split across reads.
static PARTIAL_TAG_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^</?(?:[A-Za-z0-9_][A-Za-z0-9_.]*(?:[ \t][^<>\r\n]*)?)?$")
        .expect("Invalid PARTIAL_TAG_REGEX pattern")
});

/// Whether a tag at `idx` begins a word, as the tags the instrument puts
/// around multi-line values do: they follow a space or the `=` of an option.
fn starts_word(buf: &[u8], idx: usize) -> bool {
    idx == 0 || matches!(buf[idx - 1], b' ' | b'\t' | b'=' | b'\n')
}

#[derive(Error, Debug)]
pub enum MsgReceiveError {
    #[error("SCPI response frame exceeds the {limit}-byte limit.")]
    FrameTooLarge { limit: usize },
    #[error("SCPI response XML nesting exceeds the {limit}-tag limit.")]
    XmlNestingTooDeep { limit: usize },
}

pub struct MsgRecv {
    buf: Vec<u8>,
    tagstack: Vec<(Vec<u8>, usize)>,
    parttag: Option<usize>,
    msg_end: Option<usize>,
    msg_error: Option<MsgReceiveError>,
    tag_opened_at: Option<Instant>,
    /// Whether the message has had its first open tag, which alone decides
    /// whether a frame opens.
    first_tag_seen: bool,
    last_data_at: Option<Instant>,
    max_frame_bytes: usize,
}

#[cfg_attr(coverage_nightly, coverage(off))]
impl std::fmt::Debug for MsgRecv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "MsgRecv {{ buf: {:?}, tagstack: {:?}, parttag: {:?}, msg_end: {:?}, msg_error: {:?}, tag_opened_at: {:?}, first_tag_seen: {:?}, last_data_at: {:?}, max_frame_bytes: {:?} }}",
            String::from_utf8_lossy(&self.buf),
            self.tagstack
                .iter()
                .map(|(tag, _)| String::from_utf8_lossy(tag))
                .collect::<Vec<_>>(),
            self.parttag,
            self.msg_end,
            self.msg_error,
            self.tag_opened_at,
            self.first_tag_seen,
            self.last_data_at,
            self.max_frame_bytes,
        )
    }
}

impl Default for MsgRecv {
    fn default() -> Self {
        Self::new()
    }
}

impl MsgRecv {
    pub fn new() -> Self {
        Self::with_max_frame_bytes(MAX_SCPI_FRAME_BYTES)
    }

    pub fn with_max_frame_bytes(max_frame_bytes: usize) -> Self {
        let max_frame_bytes = max_frame_bytes.max(1);
        Self {
            buf: Vec::with_capacity(max_frame_bytes.min(1024)),
            tagstack: Vec::new(),
            parttag: None,
            msg_end: None,
            msg_error: None,
            tag_opened_at: None,
            first_tag_seen: false,
            last_data_at: None,
            max_frame_bytes,
        }
    }

    pub fn try_get_msg(&mut self) -> Result<Option<Vec<u8>>, MsgReceiveError> {
        match self.msg_end {
            Some(msg_end) => {
                let msg = Vec::from_iter(self.buf.drain(0..msg_end));
                self.msg_end = None;
                let cur_error = self.msg_error.take();
                self.tagstack.clear();
                self.parttag = None;
                self.tag_opened_at = None;
                self.first_tag_seen = false;
                let _another = self.check_from_pos(0); // We know no message is waiting now.
                if let Some(err) = cur_error {
                    return Err(err);
                }
                Ok(Some(msg))
            }
            None => Ok(None),
        }
    }

    fn check_from_pos(&mut self, start_pos: usize) -> bool {
        if self.msg_end.is_some() {
            return true;
        }
        // Discard a malformed message at its terminating newline.
        if self.msg_error.is_some() {
            let from = start_pos.min(self.buf.len());
            if let Some(offset) = self.buf[from..].iter().position(|&c| c == b'\n') {
                self.msg_end = Some(from + offset + 1);
                return true;
            }
            return false;
        }
        self.parttag = None;
        let mut pos = start_pos;

        while let Some(offset) = next_delimiter(&self.buf[pos..]) {
            let idx = pos + offset;
            let c = self.buf[idx];
            if self.msg_error.is_some() {
                if c == b'\n' {
                    self.msg_end = Some(idx + 1);
                    return true;
                }
                pos += offset + 1;
                continue;
            }
            if c == b'\n' {
                if self.tagstack.is_empty() {
                    self.msg_end = Some(idx + 1);
                    self.tag_opened_at = None;
                    return true;
                }
            } else if c == b'<' {
                let candidate = &self.buf[idx..];
                if PARTIAL_TAG_REGEX.is_match(candidate) {
                    self.parttag = Some(idx);
                    return false;
                }
                if let Some(captures) = TAG_REGEX.captures(candidate) {
                    let (_a, [close, tag, end]) = captures.extract();
                    match (end, close) {
                        (b"/>", _) => {}
                        // As in the instrument's own parser, once a tag is
                        // open only tags of the same name count; others, such
                        // as `<type 'exceptions.KeyError'>` in a quoted
                        // traceback, are content.
                        _ if self
                            .tagstack
                            .first()
                            .is_some_and(|(open, _)| open.as_slice() != tag) => {}
                        // A close tag with nothing open is content.
                        (_, b"/") => {
                            if self.tagstack.pop().is_some() && self.tagstack.is_empty() {
                                self.tag_opened_at = None;
                            }
                        }
                        // As in the instrument's client, only the first open tag
                        // of a message can open a frame. One that does not begin
                        // a word, such as `<string>` in the Python error
                        // `(<string>, line 1)`, opens nothing.
                        _ if self.tagstack.is_empty()
                            && (self.first_tag_seen || !starts_word(&self.buf, idx)) =>
                        {
                            self.first_tag_seen = true;
                        }
                        (_, _) => {
                            if self.tagstack.is_empty() {
                                self.first_tag_seen = true;
                                self.tag_opened_at =
                                    Some(self.last_data_at.unwrap_or_else(Instant::now));
                            }
                            if self.tagstack.len() == MAX_XML_NESTING {
                                self.msg_error = Some(MsgReceiveError::XmlNestingTooDeep {
                                    limit: MAX_XML_NESTING,
                                });
                                self.tagstack.clear();
                                self.tag_opened_at = None;
                            } else {
                                self.tagstack.push((tag.to_vec(), idx));
                            }
                        }
                    }
                }
            }
            pos += offset + 1;
        }

        false
    }

    /// Append bytes and report whether a complete message or error is ready.
    pub fn push_data(&mut self, data: &[u8]) -> Result<bool, MsgReceiveError> {
        self.push_data_at(data, Instant::now())
    }

    fn push_data_at(&mut self, data: &[u8], now: Instant) -> Result<bool, MsgReceiveError> {
        let idle = self
            .last_data_at
            .is_some_and(|last| now.saturating_duration_since(last) > TAG_IDLE_TIMEOUT);
        let open_too_long = self
            .tag_opened_at
            .is_some_and(|opened| now.saturating_duration_since(opened) > TAG_MAX_OPEN);
        self.last_data_at = Some(now);
        if !self.tagstack.is_empty() && (idle || open_too_long) {
            log::warn!(
                "Force-closing {} unclosed tag(s) ({})",
                self.tagstack.len(),
                if idle {
                    "no data arriving"
                } else {
                    "open too long"
                }
            );
            self.tagstack.clear();
            self.tag_opened_at = None;
            self.parttag = None;
            if let Some(end) = self.buf.iter().position(|&byte| byte == b'\n') {
                self.msg_end = Some(end + 1);
            }
        }
        if self
            .buf
            .len()
            .checked_add(data.len())
            .is_none_or(|size| size > self.max_frame_bytes)
        {
            let limit = self.max_frame_bytes;
            self.buf = Vec::with_capacity(limit.min(1024));
            self.tagstack.clear();
            self.parttag = None;
            self.msg_end = None;
            self.msg_error = None;
            self.tag_opened_at = None;
            self.first_tag_seen = false;
            return Err(MsgReceiveError::FrameTooLarge { limit });
        }
        let last_pos = self.parttag.unwrap_or(self.buf.len());
        self.buf.extend_from_slice(data);
        Ok(self.check_from_pos(last_pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_push_while_message_waiting() {
        let mut receiver = MsgRecv::new();
        receiver.push_data(b"OK 1 success\n").unwrap();
        receiver.push_data(b"OK 2 also success\n").unwrap();
        let msg1 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg1, b"OK 1 success\n");
        let msg2 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg2, b"OK 2 also success\n");
        assert!(receiver.try_get_msg().unwrap().is_none());
    }

    #[test]
    fn test_push_partial_while_message_waiting() {
        let mut receiver = MsgRecv::new();
        receiver.push_data(b"OK 1 success\n").unwrap();
        receiver.push_data(b"OK 2 ").unwrap();
        receiver.push_data(b"also success\n").unwrap();
        let msg1 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg1, b"OK 1 success\n");
        let msg2 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg2, b"OK 2 also success\n");
    }

    #[test]
    fn test_push_partial_xml_tag() {
        let mut receiver = MsgRecv::new();
        receiver.push_data(b"<test").unwrap();
        receiver.push_data(b">OK 2 \n").unwrap();
        receiver
            .push_data(b"also <another>\n\n\r\n</another> success</te")
            .unwrap();

        receiver.push_data(b"st>\n").unwrap();

        let msg = receiver.try_get_msg();

        assert_eq!(
            String::from_utf8_lossy(&msg.unwrap().unwrap()),
            "<test>OK 2 \nalso <another>\n\n\r\n</another> success</test>\n"
        );
    }

    #[test]
    fn test_xml_tag_openers_split_immediately_after_angle_bracket() {
        let mut receiver = MsgRecv::new();
        assert!(!receiver.push_data(b"OK 1 <").unwrap());
        assert!(!receiver.push_data(b"quote>line one\nline two</").unwrap());
        assert!(receiver.push_data(b"quote>\n").unwrap());

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(msg, b"OK 1 <quote>line one\nline two</quote>\n");
    }

    #[test]
    fn test_simple_message() {
        let mut receiver = MsgRecv::new();
        let ready = receiver.push_data(b"OK 1 success\n").unwrap();
        assert!(ready, "Should signal message ready");

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg, b"OK 1 success\n");
    }

    #[test]
    fn test_no_message_without_newline() {
        let mut receiver = MsgRecv::new();
        let ready = receiver.push_data(b"OK 1 success").unwrap();
        assert!(!ready, "Should not signal ready without newline");

        let msg = receiver.try_get_msg().unwrap();
        assert!(msg.is_none(), "Should not have a message yet");
    }

    #[test]
    fn test_empty_message() {
        let mut receiver = MsgRecv::new();
        let ready = receiver.push_data(b"\n").unwrap();
        assert!(ready, "Empty line is still a complete message");

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg, b"\n");
    }

    #[test]
    fn test_xml_preserves_internal_newlines() {
        let mut receiver = MsgRecv::new();
        receiver
            .push_data(b"OK 1 <quote>line1\nline2\nline3</quote>\n")
            .unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert!(String::from_utf8_lossy(&msg).contains("line1\nline2\nline3"));
    }

    #[test]
    fn test_nested_xml_tags() {
        let mut receiver = MsgRecv::new();
        receiver
            .push_data(b"OK 1 <outer><inner>content\nwith\nnewlines</inner></outer>\n")
            .unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert!(String::from_utf8_lossy(&msg)
            .contains("<outer><inner>content\nwith\nnewlines</inner></outer>"));
    }

    #[test]
    fn test_nested_xml_attributes_and_empty_elements() {
        let mut receiver = MsgRecv::new();
        receiver
            .push_data(b"OK 1 <quote><TCProtocol version=\"1\"")
            .unwrap();
        receiver
            .push_data(
                b"><Collection><FilterSet Emission=\"m4\" Excitation=\"x1\"/>\n</Collection></TCProtocol></quote>\n",
            )
            .unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(
            msg,
            b"OK 1 <quote><TCProtocol version=\"1\"><Collection><FilterSet Emission=\"m4\" Excitation=\"x1\"/>\n</Collection></TCProtocol></quote>\n"
        );
    }

    #[test]
    fn test_other_tags_inside_open_tag_are_content() {
        let mut receiver = MsgRecv::new();
        assert!(!receiver
            .push_data(b"OK 1 <tag1>content</tag2>\n<tag3>\n")
            .unwrap());
        assert!(receiver.push_data(b"</tag1>\n").unwrap());

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(msg, b"OK 1 <tag1>content</tag2>\n<tag3>\n</tag1>\n");
    }

    #[test]
    fn test_internal_error_reply_with_quoted_traceback() {
        let reply: &[u8] = b"ERRor 6 Internal error: <quote.error>\n  In ../../framework/.../scpiLeaf.py, line 430:\n  ...\n>> <type 'exceptions.KeyError'>: <ngtbc.ThermalBlockControlBase object at 0xb887590> <<\n</quote.error>\n";
        let mut receiver = MsgRecv::new();
        assert!(receiver.push_data(reply).unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);

        // The same reply split inside the stray tags.
        let mut receiver = MsgRecv::new();
        let split = reply.iter().position(|&c| c == b'\'').unwrap();
        assert!(!receiver.push_data(&reply[..split]).unwrap());
        assert!(receiver.push_data(&reply[split..]).unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);
        assert!(receiver.try_get_msg().unwrap().is_none());
    }

    #[test]
    fn object_repr_in_an_unquoted_message_is_content() {
        let data: &[u8] = b"MESSage Error 1795573759.736 Exception occured in abort action <built-in method release of thread.lock object at 0x1651b258>(){}: [error] release unlocked lock\nMESSage run 1795573759.741 Minus Flag holding\nOK 55\n";
        let mut receiver = MsgRecv::new();
        assert!(receiver.push_data(data).unwrap());
        assert!(receiver
            .try_get_msg()
            .unwrap()
            .unwrap()
            .starts_with(b"MESSage Error"));
        assert_eq!(
            receiver.try_get_msg().unwrap().unwrap(),
            b"MESSage run 1795573759.741 Minus Flag holding\n"
        );
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"OK 55\n");

        // The same, split inside the repr.
        let mut receiver = MsgRecv::new();
        let split = data.windows(7).position(|w| w == b"release").unwrap();
        assert!(!receiver.push_data(&data[..split]).unwrap());
        assert!(receiver.push_data(&data[split..]).unwrap());
        receiver.try_get_msg().unwrap().unwrap();
        receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"OK 55\n");
    }

    #[test]
    fn tag_split_inside_an_attribute_waits_for_the_rest() {
        let mut receiver = MsgRecv::new();
        assert!(!receiver.push_data(b"OK 1 <data a=\"x").unwrap());
        assert!(!receiver.push_data(b"y\">line\n").unwrap());
        assert!(receiver.push_data(b"</data>\n").unwrap());
        assert_eq!(
            receiver.try_get_msg().unwrap().unwrap(),
            b"OK 1 <data a=\"xy\">line\n</data>\n"
        );
    }

    #[test]
    fn test_nested_same_name_tags() {
        let mut receiver = MsgRecv::new();
        assert!(!receiver
            .push_data(b"OK 1 <quote>a\n<quote>b\n</quote>\n")
            .unwrap());
        assert!(receiver.push_data(b"c</quote>\n").unwrap());

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(msg, b"OK 1 <quote>a\n<quote>b\n</quote>\nc</quote>\n");
    }

    #[test]
    fn test_nested_protocol_reply() {
        let reply: &[u8] = b"OK 1 <multiline.protocol>\n\tSTAGe 1 STAGE_1 <multiline.stage>\n\t\tSTEP 1 <multiline.step>\n\t\t\tHOLD 60\n\t\t</multiline.step>\n\t</multiline.stage>\n</multiline.protocol>\n";
        let split = reply.len() - b"</multiline.protocol>\n".len();
        let mut receiver = MsgRecv::new();
        assert!(!receiver.push_data(&reply[..split]).unwrap());
        assert!(receiver.push_data(&reply[split..]).unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);
    }

    #[test]
    fn close_tag_with_nothing_open_is_content() {
        let reply: &[u8] = b"ERRor 2 [Test] boom </tagx> boom\n";
        let mut receiver = MsgRecv::new();
        assert!(receiver.push_data(reply).unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);

        let mut receiver = MsgRecv::new();
        assert!(!receiver.push_data(&reply[..reply.len() - 1]).unwrap());
        assert!(receiver.push_data(b"\n").unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);
    }

    fn assert_lines_delivered(data: &[u8]) {
        let lines: Vec<&[u8]> = data.split_inclusive(|&c| c == b'\n').collect();
        for split in 0..data.len() {
            let mut receiver = MsgRecv::new();
            receiver.push_data(&data[..split]).unwrap();
            receiver.push_data(&data[split..]).unwrap();
            for line in &lines {
                assert_eq!(
                    receiver.try_get_msg().unwrap().as_deref(),
                    Some(*line),
                    "split at {split}"
                );
            }
            assert!(receiver.try_get_msg().unwrap().is_none());
        }
    }

    #[test]
    fn unknown_command_error_is_one_line() {
        assert_lines_delivered(
            b"ERRor 3 [UnknownCommand] -command=\"NOSUCHCMDX?\" --> NOSUCHCMDX? <-- Unknown Command\nOK 4 ok\n",
        );
        assert_lines_delivered(
            b"ERRor NOSUCHCMDX? [UnknownCommand] -command=\"NOSUCHCMDX?\" --> NOSUCHCMDX? <-- Unknown Command\n",
        );
    }

    #[test]
    fn python_error_location_is_not_a_tag() {
        assert_lines_delivered(
            b"ERRor 4 RET first [ParseError] --> 5 RET $[1+] <-- 1+ <-- unexpected EOF while parsing (<string>, line 1)\nOK 6 after\n",
        );
    }

    #[test]
    fn only_the_first_open_tag_of_a_message_opens_a_frame() {
        assert_lines_delivered(b"ERRor 4 x (<string>, line 1) <quote>\nOK 5\n");
        assert_lines_delivered(b"OK 4 <quote>a</quote> <quote.reply>\nOK 5\n");
    }

    #[test]
    fn tag_after_an_option_equals_sign_opens_a_frame() {
        let reply: &[u8] = b"OK 1 -value=<quote.reply>a\nb</quote.reply>\n";
        let mut receiver = MsgRecv::new();
        assert!(receiver.push_data(reply).unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), reply);
    }

    #[test]
    fn test_multiple_messages_in_one_push() {
        let mut receiver = MsgRecv::new();
        receiver.push_data(b"msg1\nmsg2\nmsg3\n").unwrap();

        let msg1 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg1, b"msg1\n");

        let msg2 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg2, b"msg2\n");

        let msg3 = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg3, b"msg3\n");

        assert!(receiver.try_get_msg().unwrap().is_none());
    }

    #[test]
    fn test_very_long_xml_content() {
        let mut receiver = MsgRecv::new();
        let long_content = "x".repeat(10000);
        let input = format!("OK 1 <data>{}</data>\n", long_content);
        receiver.push_data(input.as_bytes()).unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert!(msg.len() > 10000);
    }

    #[test]
    fn oversized_frame_is_rejected_before_append_and_receiver_recovers() {
        let mut receiver = MsgRecv::with_max_frame_bytes(8);
        assert!(!receiver.push_data(b"1234").unwrap());
        assert!(matches!(
            receiver.push_data(b"56789"),
            Err(MsgReceiveError::FrameTooLarge { limit: 8 })
        ));

        assert!(receiver.push_data(b"ok\n").unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"ok\n");
    }

    #[test]
    fn frame_at_the_size_limit_is_accepted() {
        let mut receiver = MsgRecv::with_max_frame_bytes(8);
        assert!(receiver.push_data(b"1234567\n").unwrap());
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"1234567\n");
    }

    #[test]
    fn tag_timeout_does_not_drop_the_next_read() {
        let mut receiver = MsgRecv::new();
        let start = Instant::now();
        assert!(!receiver.push_data_at(b"<quote>partial\n", start).unwrap());
        assert!(receiver
            .push_data_at(b"OK 2 success\n", start + TAG_IDLE_TIMEOUT * 2)
            .unwrap());

        assert_eq!(
            receiver.try_get_msg().unwrap().unwrap(),
            b"<quote>partial\n"
        );
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"OK 2 success\n");
    }

    #[test]
    fn slow_reply_is_not_cut_while_data_keeps_arriving() {
        let mut receiver = MsgRecv::new();
        let start = Instant::now();
        let step = TAG_IDLE_TIMEOUT / 2;
        assert!(!receiver
            .push_data_at(b"OK 7 <quote.reply>\n", start)
            .unwrap());
        for i in 1..=10u32 {
            assert!(!receiver
                .push_data_at(b"QUJDREVGR0g=\n", start + step * i)
                .unwrap());
        }
        assert!(receiver
            .push_data_at(b"</quote.reply>\n", start + step * 11)
            .unwrap());

        let msg = receiver.try_get_msg().unwrap().unwrap();
        let expected = format!(
            "OK 7 <quote.reply>\n{}</quote.reply>\n",
            "QUJDREVGR0g=\n".repeat(10)
        );
        assert_eq!(msg, expected.as_bytes());
        assert!(receiver.try_get_msg().unwrap().is_none());
    }

    #[test]
    fn tag_held_open_past_the_maximum_is_force_closed() {
        let mut receiver = MsgRecv::new();
        let start = Instant::now();
        let step = TAG_IDLE_TIMEOUT / 2;
        receiver.push_data_at(b"OK 1 <stray>\n", start).unwrap();
        let mut now = start;
        let mut closed = false;
        while now <= start + TAG_MAX_OPEN + step {
            now += step;
            if receiver.push_data_at(b"OK 2 x\n", now).unwrap() {
                closed = true;
                break;
            }
        }
        assert!(closed);
        assert_eq!(receiver.try_get_msg().unwrap().unwrap(), b"OK 1 <stray>\n");
    }

    #[test]
    fn excessive_xml_nesting_is_bounded() {
        let mut receiver = MsgRecv::new();
        let input = format!("{}\n", "<a>".repeat(MAX_XML_NESTING + 1));
        assert!(receiver.push_data(input.as_bytes()).unwrap());
        assert!(matches!(
            receiver.try_get_msg(),
            Err(MsgReceiveError::XmlNestingTooDeep {
                limit: MAX_XML_NESTING
            })
        ));
    }

    #[test]
    fn test_receiver_reset_after_error() {
        let mut receiver = MsgRecv::new();
        let input = format!("{}\n", "<a>".repeat(MAX_XML_NESTING + 1));
        receiver.push_data(input.as_bytes()).unwrap();
        assert!(receiver.try_get_msg().is_err());
        receiver.push_data(b"OK 1 success\n").unwrap();
        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg, b"OK 1 success\n");
    }

    #[test]
    fn test_latched_error_resyncs_when_newline_arrives_later() {
        let mut receiver = MsgRecv::new();
        let input = format!("OK 1 {}b", "<a>".repeat(MAX_XML_NESTING + 1));
        receiver.push_data(input.as_bytes()).unwrap();
        receiver.push_data(b"\n").unwrap();

        let result = receiver.try_get_msg();
        assert!(
            result.is_err(),
            "expected the malformed message to surface as an error, got {:?}",
            result
        );

        receiver.push_data(b"OK 2 success\n").unwrap();
        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert_eq!(&msg, b"OK 2 success\n");
    }

    #[test]
    fn test_special_xml_tag_names() {
        let mut receiver = MsgRecv::new();
        receiver
            .push_data(b"OK 1 <multiline.protocol>content</multiline.protocol>\n")
            .unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        assert!(String::from_utf8_lossy(&msg).contains("multiline.protocol"));
    }

    #[test]
    fn test_default_impl() {
        let mut receiver: MsgRecv = Default::default();
        assert!(receiver.try_get_msg().is_ok());
    }

    #[test]
    fn test_angle_brackets_in_content_not_tags() {
        let mut receiver = MsgRecv::new();
        let ip_addr_output = b"OK 123 <quote.reply>1: lo: <LOOPBACK,UP,LOWER_UP> mtu 16436\n2: eth0: <BROADCAST,MULTICAST,UP> mtu 1500\n</quote.reply>\n";
        receiver.push_data(ip_addr_output).unwrap();

        let msg = receiver.try_get_msg().unwrap().unwrap();
        let msg_str = String::from_utf8_lossy(&msg);
        assert!(
            msg_str.contains("<LOOPBACK,UP,LOWER_UP>"),
            "Should preserve angle brackets in content"
        );
        assert!(
            msg_str.contains("<BROADCAST,MULTICAST,UP>"),
            "Should preserve angle brackets in content"
        );
    }
}
