use super::*;

/// Why: an operator's password is made by a program and holds whatever an address has a
/// meaning for; the client of NATS hands on what stands in the address as it is.
#[test]
fn the_login_of_nats_is_read_as_it_is_meant() {
    let login = |address| nats(address).expect("an address").0.login;
    let user = |name: &str, password: &str| {
        Some(Login::User {
            name: name.to_string(),
            password: password.to_string(),
        })
    };
    assert_eq!(login("nats://bus"), None);
    assert_eq!(login("nats://me:s%2Fe%40c%25@bus"), user("me", "s/e@c%"));
    assert_eq!(login("nats://me:%C3%A9@bus"), user("me", "\u{e9}"));
    assert_eq!(login("nats://a, nats://me:x@b:1"), user("me", "x"));
    let token = Some(Login::Token("s/t".to_string()));
    assert_eq!(login("nats://s%2Ft@bus"), token);
    for wrong in ["nats://me:%ff@bus", "nats://a,b", "nats://", "nats://a,"] {
        assert!(nats(wrong).is_none(), "{wrong}");
    }
}

/// Why: a parameter that the driver knows and this does not would keep a coordinator
/// from a database that it reaches; one that the driver does not know, it writes to the
/// log with its value.
#[test]
fn only_a_parameter_that_the_driver_does_not_know_is_unknown() {
    let known = [
        "",
        "?",
        "?sslmode=require&sslrootcert=/ca.pem",
        "?options[search%5Fpath]=a&options%5Bx%5D=b",
        "?host=/run/postgresql&password=a%26b",
    ];
    for query in known {
        let address = format!("postgres://me@db/order{query}");
        assert!(!has_unknown_parameter(&address), "{query}");
        assert!(postgres(&address).is_some(), "{query}");
    }
    for query in ["?pasword=x", "?sslmode=require&Password=x", "?%ff=x", "?x"] {
        let address = format!("postgres://me@db/order{query}");
        assert!(has_unknown_parameter(&address), "{query}");
    }
}

/// Why: settings are shown whole where they are looked at in a debugger's or a log's
/// way.
#[test]
fn what_holds_a_password_does_not_show_it() {
    let shown = [
        format!("{:?}", postgres("postgres://me:marker@db")),
        format!("{:?}", nats("nats://me:marker@bus")),
        format!("{:?}", rabbitmq("amqp://me:marker@bus")),
        tellable("me:marker@bus").to_string(),
        tellable("http://marker").to_string(),
    ];
    assert!(shown.iter().all(|shown| !shown.contains("marker")));
    assert_eq!(tellable("50 seconds"), "50 seconds");
}
