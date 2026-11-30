//! Validation for protocol definitions submitted through qslib-server.
//!
//! InstrumentServer evaluates a protocol body while defining it. The HTTP
//! control API therefore accepts only the standard QSLib stage/step grammar;
//! arbitrary custom commands must use an Administrator-only SCPI endpoint.

use std::io::Write;

use quick_xml::events::Event;
use quick_xml::Reader;
use thiserror::Error;

use crate::com::QSConnectionError;
use crate::commands::CommandBuilder;
use crate::parser::{parse_scpi_command, ErrorResponse, SCPIArgValue, SCPICommand, Value};

const MAX_PROTOCOL_BYTES: usize = 1024 * 1024;
const MAX_STAGES: usize = 128;
const MAX_STEPS_PER_STAGE: usize = 256;
const MAX_FILTERS: usize = 64;
const MAX_TEMPERATURES: usize = 384;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("missing required protocol field {0}")]
    Missing(&'static str),
    #[error("invalid protocol: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProtocolSettings {
    pub name: String,
    pub sample_volume: f64,
    pub run_mode: String,
}

/// A standard protocol definition safe for Controller-level submission.
#[derive(Debug, Clone)]
pub struct ProtocolDefinition {
    scpi: String,
    settings: ProtocolSettings,
}

impl ProtocolDefinition {
    pub fn new(scpi: String) -> Result<Self, ProtocolError> {
        if scpi.len() > MAX_PROTOCOL_BYTES {
            return Err(invalid("definition exceeds 1 MiB"));
        }
        let command = parse_complete(&scpi)?;
        let settings = validate_protocol(&command)?;
        Ok(Self { scpi, settings })
    }

    pub fn as_str(&self) -> &str {
        &self.scpi
    }

    pub fn settings(&self) -> &ProtocolSettings {
        &self.settings
    }
}

impl CommandBuilder for ProtocolDefinition {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"PROTOCOL";

    fn write_command(&self, bytes: &mut impl Write) -> Result<(), QSConnectionError> {
        bytes.write_all(self.scpi.as_bytes())?;
        Ok(())
    }
}

/// Extract the exact QSLib definition embedded in `qsl-tcprotocol.xml`.
pub fn scpi_from_qsl_xml(xml: &str) -> Option<String> {
    xml_element_text(xml, "QSLibProtocolCommand")
}

/// Return the text of the first `element_name` element, with the five standard
/// entities resolved.  Returns None if the element is missing, if it contains any
/// other entity, or if the XML cannot be read up to the end of the element.
pub fn xml_element_text(xml: &str, element_name: &str) -> Option<String> {
    let mut reader = Reader::from_str(xml);
    let mut inside = false;
    let mut output = String::new();
    loop {
        match reader.read_event().ok()? {
            Event::Eof => return None,
            Event::Start(event) if event.name().as_ref() == element_name.as_bytes() => {
                inside = true
            }
            Event::End(event) if event.name().as_ref() == element_name.as_bytes() => {
                return inside.then_some(output)
            }
            Event::Text(text) if inside => output.push_str(text.decode().ok()?.as_ref()),
            Event::GeneralRef(reference) if inside => {
                output.push(match std::str::from_utf8(reference.as_ref()).ok()? {
                    "lt" => '<',
                    "gt" => '>',
                    "amp" => '&',
                    "quot" => '"',
                    "apos" => '\'',
                    _ => return None,
                });
            }
            _ => {}
        }
    }
}

fn parse_complete(scpi: &str) -> Result<SCPICommand, ProtocolError> {
    let mut input = scpi.as_bytes();
    let command = parse_scpi_command(&mut input)
        .map_err(|error| invalid(format!("cannot parse SCPI definition: {error}")))?;
    if !input.iter().all(u8::is_ascii_whitespace) {
        return Err(invalid(
            "definition contains trailing or malformed commands",
        ));
    }
    Ok(command)
}

fn validate_protocol(command: &SCPICommand) -> Result<ProtocolSettings, ProtocolError> {
    require_command(command, &["PROT", "PROTOCOL"])?;
    reject_unknown_options(command, &["volume", "runmode"])?;
    require_arg_count(command, 2)?;

    let name = runnable_protocol_name(scalar_text(&command.args[0])?)?.to_owned();
    let stages = command_block(&command.args[1], "protocol body")?;
    if stages.is_empty() {
        return Err(ProtocolError::Missing("stage"));
    }
    if stages.len() > MAX_STAGES {
        return Err(invalid("too many stages"));
    }
    for stage in stages {
        validate_stage(stage)?;
    }

    let sample_volume = match command.opts.get("volume") {
        Some(value) => {
            let volume = scalar_number(value, "volume")?;
            if volume <= 0.0 {
                return Err(invalid("volume must be positive"));
            }
            volume
        }
        None => 50.0,
    };
    let run_mode = match command.opts.get("runmode") {
        Some(value) => safe_token(scalar_text(value)?, "run mode")?.to_owned(),
        None => "standard".to_owned(),
    };
    Ok(ProtocolSettings {
        name,
        sample_volume,
        run_mode,
    })
}

fn validate_stage(command: &SCPICommand) -> Result<(), ProtocolError> {
    require_command(command, &["STAGE"])?;
    reject_unknown_options(command, &["repeat"])?;
    validate_positive_integer_option(command, "repeat")?;
    require_arg_count(command, 3)?;
    positive_integer(&command.args[0], "stage index")?;
    stage_label(scalar_text(&command.args[1])?)?;

    let steps = command_block(&command.args[2], "stage body")?;
    if steps.is_empty() {
        return Err(ProtocolError::Missing("step"));
    }
    if steps.len() > MAX_STEPS_PER_STAGE {
        return Err(invalid("too many steps in a stage"));
    }
    for step in steps {
        validate_step(step)?;
    }
    Ok(())
}

fn validate_step(command: &SCPICommand) -> Result<(), ProtocolError> {
    require_command(command, &["STEP"])?;
    reject_unknown_options(command, &["repeat"])?;
    validate_positive_integer_option(command, "repeat")?;
    require_arg_count(command, 2)?;
    positive_integer(&command.args[0], "step index")?;

    let body = command_block(&command.args[1], "step body")?;
    match body {
        [ramp, hold] if ramp.command == "RAMP" && hold.command == "HOLD" => {
            validate_ramp(ramp)?;
            validate_hold(hold)
        }
        [ramp, filters, collect]
            if ramp.command == "RAMP"
                && matches!(filters.command.as_str(), "HACFILT" | "HOLDANDCOLLECTFILTER")
                && collect.command == "HOLDANDCOLLECT" =>
        {
            validate_ramp(ramp)?;
            validate_filters(filters)?;
            validate_hold_and_collect(collect)
        }
        _ => Err(invalid(
            "a standard step must contain RAMP+HOLD or RAMP+HACFILT+HOLDANDCOLLECT",
        )),
    }
}

fn validate_ramp(command: &SCPICommand) -> Result<(), ProtocolError> {
    reject_unknown_options(
        command,
        &[
            "increment",
            "incrementcycle",
            "incrementstep",
            "rate",
            "cover",
        ],
    )?;
    validate_number_option(command, "increment")?;
    validate_positive_integer_option(command, "incrementcycle")?;
    validate_positive_integer_option(command, "incrementstep")?;
    if let Some(rate) = command.opts.get("rate") {
        if scalar_number(rate, "rate")? <= 0.0 {
            return Err(invalid("rate must be positive"));
        }
    }
    validate_number_option(command, "cover")?;
    if command.args.is_empty() || command.args.len() > MAX_TEMPERATURES {
        return Err(invalid("RAMP has an invalid number of temperatures"));
    }
    for value in &command.args {
        scalar_number(value, "temperature")?;
    }
    Ok(())
}

fn validate_hold(command: &SCPICommand) -> Result<(), ProtocolError> {
    reject_unknown_options(command, &["increment", "incrementcycle", "incrementstep"])?;
    validate_number_option(command, "increment")?;
    validate_positive_integer_option(command, "incrementcycle")?;
    validate_positive_integer_option(command, "incrementstep")?;
    require_arg_count(command, 1)?;
    if scalar_number(&command.args[0], "hold time")? < 0.0 {
        return Err(invalid("hold time cannot be negative"));
    }
    Ok(())
}

fn validate_filters(command: &SCPICommand) -> Result<(), ProtocolError> {
    reject_unknown_options(command, &[])?;
    if command.args.is_empty() || command.args.len() > MAX_FILTERS {
        return Err(invalid("filter command has an invalid number of filters"));
    }
    for filter in &command.args {
        match filter {
            SCPIArgValue::Scalar(value) => validate_filter_name(value_text(value)?)?,
            SCPIArgValue::List(parts) => validate_hac_filter(parts)?,
            SCPIArgValue::CommandBlock(_) => return Err(invalid("filter cannot contain commands")),
        }
    }
    Ok(())
}

fn validate_hold_and_collect(command: &SCPICommand) -> Result<(), ProtocolError> {
    reject_unknown_options(
        command,
        &[
            "increment",
            "incrementcycle",
            "incrementstep",
            "tiff",
            "quant",
            "pcr",
        ],
    )?;
    validate_number_option(command, "increment")?;
    validate_positive_integer_option(command, "incrementcycle")?;
    validate_positive_integer_option(command, "incrementstep")?;
    for name in ["tiff", "quant", "pcr"] {
        if let Some(value) = command.opts.get(name) {
            match scalar(value, name)? {
                Value::Bool(_) => {}
                _ => return Err(invalid(format!("{name} must be a boolean"))),
            }
        }
    }
    require_arg_count(command, 1)?;
    if scalar_number(&command.args[0], "collection time")? < 0.0 {
        return Err(invalid("collection time cannot be negative"));
    }
    Ok(())
}

fn validate_hac_filter(parts: &[Value]) -> Result<(), ProtocolError> {
    if !(2..=3).contains(&parts.len()) {
        return Err(invalid("invalid HAC filter"));
    }
    let emission = value_text(&parts[0])?.to_ascii_lowercase();
    let excitation = value_text(&parts[1])?.to_ascii_lowercase();
    if !channel(&emission, 'm') || !channel(&excitation, 'x') {
        return Err(invalid("invalid HAC filter channels"));
    }
    if parts.len() == 3 && !value_text(&parts[2])?.eq_ignore_ascii_case("quant") {
        return Err(invalid("invalid HAC filter mode"));
    }
    Ok(())
}

fn validate_filter_name(value: &str) -> Result<(), ProtocolError> {
    let normalized = value.to_ascii_lowercase();
    let Some((excitation, emission)) = normalized.split_once('-') else {
        return Err(invalid("invalid filter name"));
    };
    if channel(excitation, 'x') && channel(emission, 'm') {
        Ok(())
    } else {
        Err(invalid("invalid filter name"))
    }
}

fn channel(value: &str, prefix: char) -> bool {
    value.strip_prefix(prefix).is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

fn require_command(command: &SCPICommand, allowed: &[&str]) -> Result<(), ProtocolError> {
    if allowed.contains(&command.command.as_str()) {
        Ok(())
    } else {
        Err(invalid(format!(
            "command {} is not allowed here",
            command.command
        )))
    }
}

fn reject_unknown_options(command: &SCPICommand, allowed: &[&str]) -> Result<(), ProtocolError> {
    if let Some(name) = command
        .opts
        .keys()
        .find(|name| !allowed.contains(&name.as_str()))
    {
        Err(invalid(format!(
            "option -{name} is not allowed on {}",
            command.command
        )))
    } else {
        Ok(())
    }
}

fn require_arg_count(command: &SCPICommand, count: usize) -> Result<(), ProtocolError> {
    if command.args.len() == count {
        Ok(())
    } else {
        Err(invalid(format!(
            "{} expects {count} arguments, found {}",
            command.command,
            command.args.len()
        )))
    }
}

fn command_block<'a>(
    value: &'a SCPIArgValue,
    field: &str,
) -> Result<&'a [SCPICommand], ProtocolError> {
    match value {
        SCPIArgValue::CommandBlock(commands) => Ok(commands),
        _ => Err(invalid(format!("{field} is not a complete command block"))),
    }
}

fn scalar<'a>(value: &'a SCPIArgValue, field: &str) -> Result<&'a Value, ProtocolError> {
    match value {
        SCPIArgValue::Scalar(value) => Ok(value),
        _ => Err(invalid(format!("{field} must be a scalar"))),
    }
}

fn scalar_text(value: &SCPIArgValue) -> Result<&str, ProtocolError> {
    value_text(scalar(value, "value")?)
}

fn value_text(value: &Value) -> Result<&str, ProtocolError> {
    match value {
        Value::String(value) | Value::QuotedString(value) => Ok(value),
        _ => Err(invalid("value must be text")),
    }
}

fn scalar_number(value: &SCPIArgValue, field: &str) -> Result<f64, ProtocolError> {
    let number = match scalar(value, field)? {
        Value::Int(value) => *value as f64,
        Value::Float(value) => *value,
        _ => return Err(invalid(format!("{field} must be numeric"))),
    };
    if number.is_finite() {
        Ok(number)
    } else {
        Err(invalid(format!("{field} must be finite")))
    }
}

fn positive_integer(value: &SCPIArgValue, field: &str) -> Result<i64, ProtocolError> {
    match scalar(value, field)? {
        Value::Int(value) if *value > 0 => Ok(*value),
        _ => Err(invalid(format!("{field} must be a positive integer"))),
    }
}

fn validate_number_option(command: &SCPICommand, name: &str) -> Result<(), ProtocolError> {
    if let Some(value) = command.opts.get(name) {
        scalar_number(value, name)?;
    }
    Ok(())
}

fn validate_positive_integer_option(
    command: &SCPICommand,
    name: &str,
) -> Result<(), ProtocolError> {
    if let Some(value) = command.opts.get(name) {
        positive_integer(value, name)?;
    }
    Ok(())
}

/// Check a stage label against the rule used for protocols submitted through
/// qslib-server: 1 to 128 ASCII letters, digits, spaces and `_-.()`.
pub fn stage_label(value: &str) -> Result<&str, ProtocolError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || " _-.()".contains(character))
    {
        return Err(invalid(format!(
            "stage label {value:?} is not accepted by qslib-server: labels must be 1 to \
             128 characters long and contain only ASCII letters, digits, spaces and _-.()"
        )));
    }
    Ok(value)
}

/// The instrument keeps each protocol in a variable named after it, which allows only
/// letters, digits, `_` and `-` (not first), and reads number-like and boolean-like
/// run arguments as numbers and booleans, so `0123`, `1e5`, `infinity`, `nan`, `yes`
/// or `True` would name a different protocol or be read back differently.  The
/// length limit counts bytes of UTF-8.
pub fn runnable_protocol_name(value: &str) -> Result<&str, ProtocolError> {
    let ascii_digits =
        |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let number_like = (value.len() > 1 && value.starts_with('0') && ascii_digits(value))
        || value
            .split_once(['e', 'E'])
            .is_some_and(|(mantissa, exponent)| {
                ascii_digits(mantissa)
                    && ascii_digits(exponent.strip_prefix('-').unwrap_or(exponent))
            })
        || [
            "inf", "infinity", "nan", "true", "false", "yes", "no", "on", "off",
        ]
        .iter()
        .any(|word| value.eq_ignore_ascii_case(word));
    if value.is_empty()
        || value.len() > 128
        || value.starts_with('-')
        || number_like
        || !value
            .chars()
            .all(|character| character.is_alphanumeric() || "_-".contains(character))
    {
        return Err(invalid(format!(
            "protocol name {value:?} cannot be used to run a protocol on the instrument: \
             names may contain only letters, digits, '_' and '-', must not start with '-', \
             must be at most 128 bytes long in UTF-8, must not be a number other than a \
             plain whole number (so not 0123, 1e5, inf or nan), and must not be true, \
             false, yes, no, on or off in any case"
        )));
    }
    Ok(value)
}

#[cfg(feature = "python")]
fn problem_text(error: ProtocolError) -> String {
    match error {
        ProtocolError::Invalid(message) => message,
        other => other.to_string(),
    }
}

/// Return why the instrument cannot run a protocol with this name, or None.
///
/// *LLM-written.*
#[cfg(feature = "python")]
#[pyo3::pyfunction]
pub fn runnable_protocol_name_problem(name: &str) -> Option<String> {
    runnable_protocol_name(name).err().map(problem_text)
}

/// Return why qslib-server would refuse this stage label, or None.
///
/// *LLM-written.*
#[cfg(feature = "python")]
#[pyo3::pyfunction]
pub fn stage_label_problem(label: &str) -> Option<String> {
    stage_label(label).err().map(problem_text)
}

fn safe_token<'a>(value: &'a str, field: &str) -> Result<&'a str, ProtocolError> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "_-.".contains(character))
    {
        return Err(invalid(format!("{field} contains unsafe characters")));
    }
    Ok(value)
}

fn invalid(message: impl Into<String>) -> ProtocolError {
    ProtocolError::Invalid(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const STANDARD: &str = r#"PROT -volume=12 -runmode=fast exact <multiline.protocol>
    STAGE -repeat=2 1 CYCLING <multiline.stage>
        STEP 1 <multiline.step>
            RAMP -increment=-0.1 -incrementcycle=2 -incrementstep=2 95 95 95 95 95 95
            HOLD 15
        </multiline.step>
        STEP 2 <multiline.step>
            RAMP 60 60 60 60 60 60
            HACFILT m4,x1,quant x3-m5 # qslib:default_filters
            HOLDANDCOLLECT -tiff=False -quant=True -pcr=False 30
        </multiline.step>
    </multiline.stage>
</multiline.protocol>"#;

    #[test]
    fn validates_standard_protocol_and_settings() {
        let definition = ProtocolDefinition::new(STANDARD.to_owned()).unwrap();
        assert_eq!(
            definition.settings(),
            &ProtocolSettings {
                name: "exact".to_owned(),
                sample_volume: 12.0,
                run_mode: "fast".to_owned(),
            }
        );
        assert_eq!(definition.as_str(), STANDARD);
    }

    #[test]
    fn rejects_trailing_and_nested_privileged_commands() {
        for scpi in [
            format!("{STANDARD}\nPOW OFF"),
            STANDARD.replace(
                "    </multiline.stage>",
                "        :SYST:EXEC \"touch /tmp/pwned\"\n    </multiline.stage>",
            ),
            STANDARD.replace(
                "            HOLD 15",
                "            FILE:WRITE /data/vendor/IS/pwned value",
            ),
            STANDARD.replace("            HOLD 15", "            VAR payload danger"),
            STANDARD.replace("            HOLD 15", "            RAMP $(:SYST:EXEC?)"),
        ] {
            assert!(
                ProtocolDefinition::new(scpi).is_err(),
                "unsafe protocol was accepted"
            );
        }
    }

    #[test]
    fn rejects_custom_and_incompletely_parsed_blocks() {
        let custom = STANDARD.replace("            HOLD 15", "            CUSTOM 15");
        assert!(ProtocolDefinition::new(custom).is_err());

        let malformed = STANDARD.replace(
            "            HOLD 15",
            "            HOLD 15\n            @bad",
        );
        assert!(ProtocolDefinition::new(malformed).is_err());

        let prerun = STANDARD.replace(
            "    STAGE",
            "    PRERUN <multiline.prerun>\n        SYST:EXEC pwned\n    </multiline.prerun>\n    STAGE",
        );
        assert!(ProtocolDefinition::new(prerun).is_err());
    }

    #[test]
    fn rejects_protocol_names_the_instrument_cannot_run() {
        for name in [
            "\"my protocol\"",
            "\"a(1)\"",
            "\"-dash\"",
            "\"semi;colon\"",
            "\"dollar$x\"",
            "exact.v2",
            "\".hidden\"",
            "\"0123\"",
            "\"00\"",
            "\"1e5\"",
            "\"1E-5\"",
            "\"Infinity\"",
            "\"inf\"",
            "\"NaN\"",
            "\"True\"",
            "\"yes\"",
            "\"off\"",
        ] {
            let scpi = STANDARD.replace(" exact ", &format!(" {name} "));
            let error = ProtocolDefinition::new(scpi).unwrap_err().to_string();
            assert!(
                error.contains("letters, digits, '_' and '-'"),
                "{name}: {error}"
            );
        }
        for name in [
            "my-protocol_1",
            "2step",
            "\"123\"",
            "\"0\"",
            "1e5x",
            "\"none\"",
            "Infinity1",
            "\u{e9}t\u{e9}",
        ] {
            let scpi = STANDARD.replace(" exact ", &format!(" {name} "));
            assert_eq!(
                ProtocolDefinition::new(scpi).unwrap().settings().name,
                name.trim_matches('"')
            );
        }
    }

    #[test]
    fn extracts_entity_escaped_qsl_protocol() {
        let xml = "<QSTCProtocol><QSLibProtocolCommand>PROT exact &lt;multiline.protocol&gt;&lt;/multiline.protocol&gt;</QSLibProtocolCommand></QSTCProtocol>";
        assert_eq!(
            scpi_from_qsl_xml(xml).as_deref(),
            Some("PROT exact <multiline.protocol></multiline.protocol>")
        );
    }

    #[test]
    fn element_text_policy() {
        assert_eq!(
            xml_element_text("<a><b>one</b><b>two</b></a>", "b").as_deref(),
            Some("one")
        );
        assert_eq!(
            xml_element_text("<a><b> </b><b>two</b></a>", "b").as_deref(),
            Some(" ")
        );
        assert_eq!(xml_element_text("<a><b>x &nbsp; y</b></a>", "b"), None);
        assert_eq!(xml_element_text("<a><c>x</c></a>", "b"), None);
        assert_eq!(xml_element_text("<a><b>x</c></a>", "b"), None);
    }

    #[test]
    fn rejects_non_positive_ramp_rate() {
        for rate in ["0", "-5", "0.0"] {
            let scpi = STANDARD.replace("RAMP 60", &format!("RAMP -rate={rate} 60"));
            let error = ProtocolDefinition::new(scpi).unwrap_err().to_string();
            assert!(error.contains("rate must be positive"), "{rate}: {error}");
        }
        let scpi = STANDARD.replace("RAMP 60", "RAMP -rate=37.5 60");
        ProtocolDefinition::new(scpi).unwrap();
    }

    #[test]
    fn protocol_name_length_counts_bytes() {
        assert!(runnable_protocol_name(&"a".repeat(128)).is_ok());
        assert!(runnable_protocol_name(&"a".repeat(129)).is_err());
        assert!(runnable_protocol_name(&"\u{e9}".repeat(64)).is_ok());
        assert!(runnable_protocol_name(&"\u{e9}".repeat(65)).is_err());
    }

    #[test]
    fn stage_label_rule() {
        for label in ["STAGE_1", "_HOLD", "a label", "Anneal (slow) 1.5"] {
            assert!(stage_label(label).is_ok(), "{label}");
        }
        for label in [
            "",
            "semi;colon",
            "\u{c9}tape 1",
            "tab\tlabel",
            &"a".repeat(129),
        ] {
            assert!(stage_label(label).is_err(), "{label:?}");
        }
    }
}
