use super::*;

/// One value of every error of this crate's own.
fn samples() -> Vec<Box<dyn Diagnostic>> {
    let text = String::new;
    let own = [
        Wrong::Usage { argument: text() },
        Wrong::NoFile { path: text() },
        Wrong::NoComponents { path: text() },
        Wrong::NoLaunch { component: text() },
        Wrong::NoScheduler { component: text() },
        Wrong::LogLevel { value: text() },
        Wrong::System {
            ext_err_txt: text(),
        },
    ];
    let own = own.map(|error| Box::new(error) as Box<dyn Diagnostic>);
    own.into_iter().collect()
}

/// Why: an error without a message would be told to an author as a code, and a message
/// whose variable no error gives as a hole.
#[test]
fn every_error_has_its_message() {
    let (krate, messages) = EN_US;
    let problems = coded_diagnostic::catalog::check(krate, messages, &samples());
    assert!(problems.is_empty(), "{problems:?}");
    for sample in samples() {
        let told = Why::Here(Report::of(&*sample)).to_string();
        assert!(!told.contains(krate), "a sentence, not its code: {told}");
    }
}

/// Why: what the scheduler refuses, as it is registered, comes as angzarr-app's error, which
/// has no words for it.
#[test]
fn what_the_scheduler_refuses_is_told_in_words() {
    let id = angzarr_scheduler::EN_US.1.lines().find_map(|line| {
        let (id, message) = line.split_once(" = ")?;
        (!message.contains('{') && !id.starts_with('#')).then(|| id.to_string())
    });
    let cause = Report::new(id.expect("one without an arg"));
    let code = cause.code().to_string();
    let told = Why::from(HostError::Register { cause }).to_string();
    assert!(!told.contains(&code), "{told}");
}
