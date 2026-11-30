use qslib::commands::{PossibleRunProgress, QuickStatus};

pub(super) fn parse_server_protocol(scpi: &str) -> Result<qslib::protocol::Protocol, String> {
    let command = qslib::parser::Command::try_from(scpi).map_err(|error| error.to_string())?;
    qslib::protocol::Protocol::from_scpicommand(&command).map_err(|error| error.to_string())
}

pub(super) fn quick_status_bodies(
    status: &QuickStatus,
    remaining_time_s: Option<i64>,
) -> (String, String) {
    let mut plain = status.to_string();
    plain.push_str("\nSet Temperatures: ");
    plain.push_str(&format!(
        "zones {:?}, fans {:?}, cover {:.1}°C",
        status.set_temperatures.zones, status.set_temperatures.fans, status.set_temperatures.cover
    ));
    plain.push_str("\nRun Status: ");
    match &status.runprogress {
        PossibleRunProgress::Running(progress) if progress.reports_no_stage() => plain.push_str(
            &format!("Running {}: no stage reported", progress.run_title),
        ),
        PossibleRunProgress::Running(progress) => plain.push_str(&format!(
            "Running {}: Stage {}, Cycle {}, Step {}",
            progress.run_title, progress.stage, progress.cycle, progress.step
        )),
        PossibleRunProgress::NotRunning(_) => plain.push_str("Not Running"),
    }
    if let Some(seconds) = remaining_time_s {
        plain.push_str(&format!(
            "\nEstimated time remaining: {}",
            format_duration_secs(seconds)
        ));
    }
    let html = format!("<pre>{}</pre>", html_escape(&plain));
    (plain, html)
}

pub(super) fn status_list_bodies(entries: &[(String, String)]) -> (String, String) {
    let mut plain = String::new();
    let mut html = String::from("<ul>");
    for (index, (machine, status)) in entries.iter().enumerate() {
        if index > 0 {
            plain.push('\n');
        }
        plain.push_str(machine);
        plain.push_str(": ");
        plain.push_str(status);

        html.push_str("<li><span>");
        html.push_str(&html_escape(machine));
        html.push_str("</span>: ");
        html.push_str(&html_escape(status));
        html.push_str("</li>");
    }
    html.push_str("</ul>");
    (plain, html)
}

pub(super) fn get_commands_list() -> String {
    "<b>Available commands:</b><ul>\
    <li><code>!status [machine]</code> - Show status of machine(s)</li>\
    <li><code>!protocol &lt;machine&gt;</code> - Show currently running protocol</li>\
    <li><code>!command &lt;machine&gt; &lt;command&gt;</code> - Send raw SCPI (explicit opt-in)</li>\
    <li><code>!close &lt;machine&gt;</code> - Close drawer and lower cover (requires control)</li>\
    <li><code>!open &lt;machine&gt;</code> - Open drawer (requires control)</li>\
    <li><code>!abort &lt;machine&gt;</code> - Abort current run (requires control)</li>\
    <li><code>!stop &lt;machine&gt;</code> - Stop current run (requires control)</li>\
    <li><code>!power &lt;machine&gt; [on|off]</code> - Show or set machine power (control required for on/off)</li>\
    <li><code>!help [command]</code> - Show this help or detailed help for a command</li>\
    </ul>Use <code>!help &lt;command&gt;</code> for detailed documentation."
        .to_string()
}

fn get_command_help(command: &str) -> String {
    match command.to_lowercase().as_str() {
        "status" => {
            "<b>!status [machine]</b><br>\
            Shows the status of one or all machines.<br>\
            <br>\
            <b>Usage:</b><br>\
            • <code>!status</code> - Show status of all machines<br>\
            • <code>!status &lt;machine&gt;</code> - Show status of a specific machine<br>\
            <br>\
            <b>Information shown:</b><br>\
            • Power status (on/off)<br>\
            • Cover heat status and temperature<br>\
            • Current run progress (if running) or idle status<br>\
            • Estimated time remaining (if running)".to_string()
        }
        "command" => {
            "<b>!command &lt;machine&gt; &lt;command&gt;</b><br>\
            Sends a raw command to the specified machine and returns the response.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!command &lt;machine&gt; &lt;command&gt;</code><br>\
            <br>\
            <b>Example:</b><br>\
            <code>!command qs1 GETRUNINFO</code><br>\
            <br>\
            Direct mode uses a temporary Controller connection. qslib-server mode requires \
            a server started with <code>--enable-raw-scpi</code> and starts the command at \
            Observer access. Only queries are allowed unless the token is a Controller on a \
            server with <code>--allow-controls</code> and <code>--allow-file-writes</code>."
                .to_string()
        }
        "close" => {
            "<b>!close &lt;machine&gt;</b><br>\
            Closes the drawer and lowers the cover on the specified machine.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!close &lt;machine&gt;</code><br>\
            <br>\
            <b>Note:</b> This command requires control permissions to be enabled.".to_string()
        }
        "open" => {
            "<b>!open &lt;machine&gt;</b><br>\
            Opens the drawer on the specified machine.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!open &lt;machine&gt;</code><br>\
            <br>\
            <b>Note:</b> This command requires control permissions to be enabled.".to_string()
        }
        "abort" => {
            "<b>!abort &lt;machine&gt;</b><br>\
            Aborts the currently running experiment on the specified machine.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!abort &lt;machine&gt;</code><br>\
            <br>\
            <b>Note:</b> This command requires control permissions to be enabled. \
            The access level is temporarily elevated to Controller for the operation.".to_string()
        }
        "stop" => {
            "<b>!stop &lt;machine&gt;</b><br>\
            Stops the currently running experiment on the specified machine.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!stop &lt;machine&gt;</code><br>\
            <br>\
            <b>Note:</b> This command requires control permissions to be enabled. \
            The access level is temporarily elevated to Controller for the operation.".to_string()
        }
        "protocol" => {
            "<b>!protocol &lt;machine&gt;</b><br>\
            Shows the currently running protocol for the specified machine.<br>\
            <br>\
            <b>Usage:</b><br>\
            <code>!protocol &lt;machine&gt;</code><br>\
            <br>\
            <b>Example:</b><br>\
            <code>!protocol qs1</code><br>\
            <br>\
            Displays the protocol in the same human-readable form as qslib's Python \
            interface: name, sample volume, run mode, default filters, and each stage's \
            steps with temperatures, durations, cycling, increments, and collection settings.<br>\
            <br>\
            If a run is in progress, the current stage and step are highlighted and the \
            current cycle is shown next to the stage.".to_string()
        }
        "power" => {
            "<b>!power &lt;machine&gt; [on|off]</b><br>\
            Shows or controls the machine's operational power (lamp, temperature control, etc.).<br>\
            <br>\
            <b>Usage:</b><br>\
            • <code>!power &lt;machine&gt;</code> - Show current power status<br>\
            • <code>!power &lt;machine&gt; on</code> - Turn power on<br>\
            • <code>!power &lt;machine&gt; off</code> - Turn power off<br>\
            <br>\
            <b>Examples:</b><br>\
            <code>!power qs1</code> - Check power status<br>\
            <code>!power qs1 on</code> - Turn power on<br>\
            <code>!power qs1 off</code> - Turn power off<br>\
            <br>\
            <b>Note:</b> Changing power (on/off) requires control permissions to be enabled. \
            Turning power off does not turn off the machine itself, just powers down the lamp and \
            temperature control systems. It will do so even if there is currently a run. \
            The access level is temporarily elevated to Controller for the operation.".to_string()
        }
        "help" => {
            "<b>!help [command]</b><br>\
            Shows help information for commands.<br>\
            <br>\
            <b>Usage:</b><br>\
            • <code>!help</code> - Show list of all available commands<br>\
            • <code>!help &lt;command&gt;</code> - Show detailed documentation for a specific command<br>\
            <br>\
            <b>Example:</b><br>\
            <code>!help status</code>".to_string()
        }
        _ => {
            format!(
                "Unknown command: <code>{}</code><br>\
                Use <code>!help</code> to see available commands.",
                html_escape(command)
            )
        }
    }
}

pub(super) fn command_help_bodies(command: &str) -> (String, String) {
    let html = get_command_help(command);
    let plain = match command.to_ascii_lowercase().as_str() {
        "status" | "command" | "close" | "open" | "abort" | "stop" | "protocol" | "power"
        | "help" => html.clone(),
        _ => format!("Unknown command: {command}\nUse !help to see available commands."),
    };
    (plain, html)
}

pub(super) fn text_message_bodies(message: &str) -> (String, String) {
    (message.to_string(), html_escape(message))
}

pub(super) fn format_duration_secs(seconds: i64) -> String {
    let seconds = seconds.max(0);
    let h = seconds / 3600;
    let m = (seconds % 3600) / 60;
    let s = seconds % 60;
    if h > 0 {
        if m > 0 {
            format!("{}h{}m", h, m)
        } else {
            format!("{}h", h)
        }
    } else if m > 0 {
        if s > 0 {
            format!("{}m{}s", m, s)
        } else {
            format!("{}m", m)
        }
    } else {
        format!("{}s", s)
    }
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// Plain text follows Protocol's display; HTML preserves the stage hierarchy.
pub(super) fn render_protocol(
    protocol: &qslib::protocol::Protocol,
    current_stage: Option<i64>,
    current_step: Option<i64>,
    current_cycle: Option<i64>,
) -> (String, String) {
    let mut plain = String::new();
    for (i, line) in protocol
        .info_lines(current_stage, current_step, current_cycle)
        .iter()
        .enumerate()
    {
        if i > 0 {
            plain.push('\n');
        }
        plain.push_str(&line.text);
        if line.current {
            plain.push_str("  ⟵ current");
        }
    }

    let html = protocol_view_html(&protocol.view(current_stage, current_step, current_cycle));
    (plain, html)
}

fn html_span(text: &str, current: bool) -> String {
    let escaped = html_escape(text);
    if current {
        format!("<b>{}</b>", escaped)
    } else {
        escaped
    }
}

fn protocol_view_html(view: &qslib::protocol::ProtocolView) -> String {
    let mut html = String::new();

    html.push_str("<p><b>Run Protocol ");
    html.push_str(&html_escape(&view.name));
    html.push_str("</b>");
    if !view.details.is_empty() {
        html.push_str(" — ");
        html.push_str(&html_escape(&view.details.join(", ")));
    }
    html.push_str("</p>");

    if let Some(df) = &view.default_filters {
        html.push_str("<p><i>Default filters: ");
        html.push_str(&html_escape(df));
        html.push_str("</i></p>");
    }

    html.push_str("<ol>");
    for stage in &view.stages {
        html.push_str("<li>");

        let mut head = stage.summary.clone();
        if let Some(cycle) = &stage.cycle {
            head.push_str(" — ");
            head.push_str(cycle);
        }
        html.push_str(&html_span(&head, stage.current));

        if stage.steps.len() == 1 {
            html.push_str(": ");
            html.push_str(&html_span(&stage.steps[0].text, stage.steps[0].current));
        } else if !stage.steps.is_empty() {
            html.push_str("<ol>");
            for step in &stage.steps {
                html.push_str("<li>");
                html.push_str(&html_span(&step.text, step.current));
                html.push_str("</li>");
            }
            html.push_str("</ol>");
        }

        html.push_str("</li>");
    }
    html.push_str("</ol>");

    html
}

#[cfg(test)]
mod tests {
    use super::*;
    use qslib::commands::PowerStatus;
    use qslib::parser::Command;
    use qslib::protocol::Protocol;

    #[test]
    fn test_html_escape() {
        assert_eq!(html_escape("a & b <c> \"d\""), "a &amp; b &lt;c&gt; \"d\"");
        assert_eq!(html_escape("plain text"), "plain text");
    }

    #[test]
    fn dynamic_text_bodies_preserve_plain_text_and_escape_formatted_html_once() {
        for message in [
            "status: run <unsafe> & ready",
            "event: Ended </li><script>alert(1)</script>",
            "raw: OK <value> &amp; literal",
        ] {
            let (plain, html) = text_message_bodies(message);
            assert_eq!(plain, message);
            assert_eq!(html, html_escape(message));
        }

        let (_, raw_html) = text_message_bodies("OK <value> &amp; literal");
        assert_eq!(raw_html, "OK &lt;value&gt; &amp;amp; literal");
        assert!(!raw_html.contains("<value>"));
    }

    #[test]
    fn status_list_escapes_machine_names_and_status_text() {
        let entries = vec![(
            "machine<script>".to_string(),
            "running <experiment> & waiting".to_string(),
        )];
        let (plain, html) = status_list_bodies(&entries);

        assert_eq!(plain, "machine<script>: running <experiment> & waiting");
        assert_eq!(
            html,
            "<ul><li><span>machine&lt;script&gt;</span>: running &lt;experiment&gt; &amp; waiting</li></ul>"
        );
    }

    #[test]
    fn quick_status_escapes_run_fields_without_changing_plain_text() {
        let status = QuickStatus {
            power: PowerStatus::On,
            drawer: qslib::commands::DrawerStatus::Closed,
            cover: qslib::commands::CoverHeatStatus {
                on: true,
                temperature: 95.0,
            },
            temperature_control: qslib::commands::TemperatureControlStatus {
                zones: vec![true],
                fans: vec![false],
                cover: true,
            },
            sample_temperatures: vec![60.0],
            block_temperatures: vec![59.9],
            set_temperatures: qslib::commands::SetTemperatures {
                zones: vec![60.0],
                fans: vec![40.0],
                cover: 95.0,
            },
            runprogress: PossibleRunProgress::Running(qslib::commands::RunProgress {
                run_mode: "standard".into(),
                step: "1<script>".into(),
                run_title: "assay & <unsafe>".into(),
                cycle: "2>1".into(),
                stage: "3<4".into(),
            }),
        };

        let (plain, html) = quick_status_bodies(&status, Some(90));
        assert!(plain.contains("assay & <unsafe>"));
        assert!(plain.contains("Stage 3<4, Cycle 2>1, Step 1<script>"));
        assert!(html.starts_with("<pre>"));
        assert!(html.contains("assay &amp; &lt;unsafe&gt;"));
        assert!(html.contains("Stage 3&lt;4, Cycle 2&gt;1, Step 1&lt;script&gt;"));
        assert!(!html.contains("<unsafe>"));
        assert!(!html.contains("<script>"));
    }

    #[test]
    fn quick_status_shows_run_without_stage() {
        let status = QuickStatus {
            power: PowerStatus::On,
            drawer: qslib::commands::DrawerStatus::Closed,
            cover: qslib::commands::CoverHeatStatus {
                on: true,
                temperature: 95.0,
            },
            temperature_control: qslib::commands::TemperatureControlStatus {
                zones: vec![true],
                fans: vec![false],
                cover: true,
            },
            sample_temperatures: vec![25.0],
            block_temperatures: vec![25.0],
            set_temperatures: qslib::commands::SetTemperatures {
                zones: vec![25.0],
                fans: vec![40.0],
                cover: 95.0,
            },
            runprogress: PossibleRunProgress::Running(qslib::commands::RunProgress {
                run_mode: "standard".into(),
                step: "-".into(),
                run_title: "mc88-direct".into(),
                cycle: "-".into(),
                stage: "-".into(),
            }),
        };

        let (plain, _) = quick_status_bodies(&status, None);
        assert!(plain.contains("Run Status: Running mc88-direct: no stage reported"));
    }

    #[test]
    fn unknown_help_escapes_only_the_formatted_body() {
        let (plain, html) = command_help_bodies("<script>&amp;");
        assert!(plain.contains("<script>&amp;"));
        assert!(html.contains("<code>&lt;script&gt;&amp;amp;</code>"));
        assert!(!html.contains("<code><script>"));
    }

    #[test]
    fn test_format_duration_secs() {
        assert_eq!(format_duration_secs(0), "0s");
        assert_eq!(format_duration_secs(-5), "0s");
        assert_eq!(format_duration_secs(45), "45s");
        assert_eq!(format_duration_secs(60), "1m");
        assert_eq!(format_duration_secs(90), "1m30s");
        assert_eq!(format_duration_secs(3600), "1h");
        assert_eq!(format_duration_secs(3600 + 23 * 60), "1h23m");
        assert_eq!(format_duration_secs(2 * 3600 + 5), "2h");
    }

    const MULTI_STAGE: &str = "PROT -volume=25 -runmode=standard qpcr <multiline.protocol>\n\tSTAGE 1 _HOLD <multiline.stage>\n\t\tSTEP 1 <multiline.step>\n\t\t\tRAMP 95\n\t\t\tHOLD 120\n\t\t</multiline.step>\n\t</multiline.stage>\n\tSTAGE -repeat=40 2 _CYCLE <multiline.stage>\n\t\tSTEP 1 <multiline.step>\n\t\t\tRAMP 95\n\t\t\tHOLD 15\n\t\t</multiline.step>\n\t\tSTEP 2 <multiline.step>\n\t\t\tRAMP 60\n\t\t\tHACFILT x1-m4\n\t\t\tHOLDANDCOLLECT 60\n\t\t</multiline.step>\n\t</multiline.stage>\n</multiline.protocol>";

    #[test]
    fn test_render_protocol_plain_matches_display() {
        let protocol_string = "PROTOCOL -volume=50.0 -runmode=standard test_protocol <multiline.protocol>\n\tSTAGE 1 _HOLD_1 <multiline.stage>\n\t\tSTEP 1 <multiline.step>\n\t\t\tRAMP 60.0 60.0 60.0 60.0 60.0 60.0\n\t\t\tHOLD 60\n\t\t</multiline.step>\n\t</multiline.stage>\n</multiline.protocol>";
        let cmd = Command::try_from(protocol_string).expect("parse command");
        let protocol = Protocol::from_scpicommand(&cmd).expect("parse protocol");

        let (plain, html) = render_protocol(&protocol, None, None, None);

        assert_eq!(plain, protocol.to_string());

        assert!(!html.contains("<pre>"));
        assert!(html.contains("<ol>"));
        assert!(html.contains("<li>"));
        assert!(html.contains("<b>Run Protocol test_protocol</b>"));
    }

    #[test]
    fn test_parse_server_protocol_uses_authoritative_scpi() {
        let protocol = parse_server_protocol(MULTI_STAGE).expect("parse server protocol");
        assert_eq!(protocol.name, "qpcr");
        assert_eq!(protocol.stages.len(), 2);
    }

    #[test]
    fn test_render_protocol_highlights_current() {
        let cmd = Command::try_from(MULTI_STAGE).expect("parse command");
        let protocol = Protocol::from_scpicommand(&cmd).expect("parse protocol");

        let (plain, html) = render_protocol(&protocol, Some(2), Some(2), Some(12));

        assert!(plain.contains("cycle 12/40"));
        assert!(html.contains("<b>Stage with 40 cycles (total duration 50m) — cycle 12/40</b>"));

        assert!(plain.contains("60.00°C for 60s/cycle (collects x1-m4)  ⟵ current"));
        assert!(html.contains("<b>60.00°C for 60s/cycle (collects x1-m4)</b>"));

        assert!(!plain.contains("15s/cycle  ⟵"));
        assert!(!html.contains("<b>95.00°C for 15s/cycle</b>"));
    }

    #[test]
    fn test_render_protocol_idle_no_marks() {
        let cmd = Command::try_from(MULTI_STAGE).expect("parse command");
        let protocol = Protocol::from_scpicommand(&cmd).expect("parse protocol");
        let (plain, html) = render_protocol(&protocol, None, None, None);
        assert!(!plain.contains("⟵"));
        assert_eq!(html.matches("<b>").count(), 1);
    }
}
