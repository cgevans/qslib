use anyhow::{Context, Result, bail};
use influxdb2::models::DataPoint;
use std::collections::HashSet;

pub(crate) fn parse_data_point(line: &str, machine: &str) -> Result<DataPoint> {
    let line = line.trim();
    if line.is_empty() {
        bail!("empty line protocol");
    }

    let head_end = delimiter_position(line, ' ', false)?
        .ok_or_else(|| anyhow::anyhow!("line protocol is missing fields"))?;
    let head = &line[..head_end];
    let fields_and_timestamp = line[head_end..].trim_start();
    if fields_and_timestamp.is_empty() {
        bail!("line protocol is missing fields");
    }

    let field_end = delimiter_position(fields_and_timestamp, ' ', true)?;
    let (fields, timestamp) = match field_end {
        Some(index) => {
            let timestamp = fields_and_timestamp[index..].trim();
            if timestamp.is_empty() || timestamp.contains(char::is_whitespace) {
                bail!("invalid line protocol timestamp");
            }
            (
                &fields_and_timestamp[..index],
                Some(
                    timestamp
                        .parse::<i64>()
                        .context("invalid line protocol timestamp")?,
                ),
            )
        }
        None => (fields_and_timestamp, None),
    };

    let mut head_parts = split_unescaped(head, ',', false)?;
    let measurement = unescape(
        head_parts
            .next()
            .ok_or_else(|| anyhow::anyhow!("line protocol is missing a measurement"))?,
    )?;
    if measurement.is_empty() {
        bail!("line protocol is missing a measurement");
    }

    let mut builder = DataPoint::builder(measurement);
    let mut tag_keys = HashSet::new();
    for tag in head_parts {
        let (key, value) = split_assignment(tag, false)?;
        let key = unescape(key)?;
        let value = unescape(value)?;
        if key.is_empty() || !tag_keys.insert(key.clone()) {
            bail!("invalid or duplicate tag key");
        }
        builder = builder.tag(key, value);
    }
    builder = builder.tag("machine", machine);

    let mut field_keys = HashSet::new();
    for field in split_unescaped(fields, ',', true)? {
        let (key, value) = split_assignment(field, true)?;
        let key = unescape(key)?;
        if key.is_empty() || !field_keys.insert(key.clone()) {
            bail!("invalid or duplicate field key");
        }
        builder = if let Some(value) = parse_string_field(value)? {
            builder.field(key, value)
        } else if let Some(value) = value.strip_suffix('i') {
            builder.field(
                key,
                value
                    .parse::<i64>()
                    .context("invalid integer field value")?,
            )
        } else if matches!(value, "t" | "T" | "true" | "True" | "TRUE") {
            builder.field(key, true)
        } else if matches!(value, "f" | "F" | "false" | "False" | "FALSE") {
            builder.field(key, false)
        } else {
            let value = value
                .parse::<f64>()
                .context("invalid unquoted field value")?;
            if !value.is_finite() {
                bail!("non-finite field value");
            }
            builder.field(key, value)
        };
    }

    if let Some(timestamp) = timestamp {
        builder = builder.timestamp(timestamp);
    }
    builder.build().map_err(Into::into)
}

fn delimiter_position(input: &str, delimiter: char, quoted: bool) -> Result<Option<usize>> {
    let mut escaped = false;
    let mut in_quotes = false;
    for (index, character) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if character == '\\' {
            escaped = true;
        } else if quoted && character == '"' {
            in_quotes = !in_quotes;
        } else if character == delimiter && !in_quotes {
            return Ok(Some(index));
        }
    }
    if escaped {
        bail!("line protocol ends with an escape");
    }
    if in_quotes {
        bail!("unterminated string field");
    }
    Ok(None)
}

fn split_unescaped(
    input: &str,
    delimiter: char,
    quoted: bool,
) -> Result<impl Iterator<Item = &str>> {
    let mut positions = Vec::new();
    let mut remainder = input;
    let mut offset = 0;
    while let Some(index) = delimiter_position(remainder, delimiter, quoted)? {
        positions.push(offset + index);
        offset += index + delimiter.len_utf8();
        remainder = &input[offset..];
    }
    positions.push(input.len());

    let mut start = 0;
    let parts = positions.into_iter().map(move |end| {
        let part = &input[start..end];
        start = end.saturating_add(delimiter.len_utf8());
        part
    });
    Ok(parts)
}

fn split_assignment(input: &str, quoted: bool) -> Result<(&str, &str)> {
    let index = delimiter_position(input, '=', quoted)?
        .ok_or_else(|| anyhow::anyhow!("line protocol entry is missing '='"))?;
    let (key, value) = input.split_at(index);
    let value = &value['='.len_utf8()..];
    if key.is_empty() || value.is_empty() {
        bail!("line protocol entry has an empty key or value");
    }
    Ok((key, value))
}

fn unescape(input: &str) -> Result<String> {
    let mut output = String::with_capacity(input.len());
    let mut characters = input.chars();
    while let Some(character) = characters.next() {
        if character == '\\' {
            output.push(
                characters
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("line protocol ends with an escape"))?,
            );
        } else {
            output.push(character);
        }
    }
    Ok(output)
}

fn parse_string_field(input: &str) -> Result<Option<String>> {
    if !input.starts_with('"') {
        return Ok(None);
    }
    if input.len() < 2 || !input.ends_with('"') {
        bail!("unterminated string field");
    }
    Ok(Some(unescape(&input[1..input.len() - 1])?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use influxdb2::models::WriteDataPoint;

    fn write(point: DataPoint) -> String {
        let mut output = Vec::new();
        point.write_data_point_to(&mut output).unwrap();
        String::from_utf8(output).unwrap()
    }

    #[test]
    fn preserves_timestamp_and_escaped_values() {
        let line = r#"plate\,data,tag\ key=value\,x sample="a,b \"quoted\" \\ path",count=2i,ok=true,value=1.5 123456789"#;
        let output = write(parse_data_point(line, "quant 1").unwrap());

        assert!(output.starts_with(r#"plate\,data,machine=quant\ 1,tag\ key=value\,x "#));
        assert!(output.contains(r#"sample="a,b \"quoted\" \ path""#));
        assert!(output.contains("count=2i"));
        assert!(output.contains("ok=t"));
        assert!(output.ends_with(" 123456789\n"));
    }

    #[test]
    fn permits_a_missing_timestamp_without_inventing_one() {
        let output = write(parse_data_point("value,source=test reading=1", "quant").unwrap());
        assert_eq!(output, "value,machine=quant,source=test reading=1\n");
    }

    #[test]
    fn rejects_malformed_or_ambiguous_input() {
        for line in [
            "",
            "measurement",
            "measurement tag",
            "measurement value=not-a-number",
            "measurement value=\"unterminated",
            "measurement key=1,key=2",
            "measurement,tag=one,tag=two value=1",
            "measurement value=1 12 extra",
            "measurement value=1\\",
        ] {
            assert!(parse_data_point(line, "quant").is_err(), "{line:?}");
        }
    }
}
