//! The command line. It takes no user, password, token or code: every program of the machine can read it.

use std::ffi::OsString;
use std::path::PathBuf;

use lexopt::prelude::{Long, Short, Value, ValueExt as _};

use malachi_client::format::Zone;
use malachi_client::http::Plaintext;

use crate::prefs::Choice;

/// Where a node on this machine has its console, unless told otherwise.
const HERE: &str = "http://localhost:4041";

pub(crate) const HELP: &str = "\
The console of a Malachi node, in a terminal.

Usage: malachi-tui [options] [address]

  address                the node's console, http://localhost:4041 when left out

Login:
  --no-browser           do not open a browser: show the address, and take the code it gives
  --login-url <address>  the address of the same node for the browser, when it is another one
  --ca-file <path>       trust the certificates in this PEM file too, as the CA of a node that is your own
  --allow-plaintext      send the session over HTTP to another machine, where the network can read it

Appearance, kept for the next time only when chosen inside:
  --theme <auto|light|dark>
  --background <terminal|painted>
  --color <auto|truecolor|256|16|none>
  --glyphs <unicode|nerd|ascii>
  --mouse <on|off>       --no-mouse is the same as --mouse off
  --locale <auto|en_US|pt_BR>

Times:
  --timezone <name>      where the times shown and typed are, as in America/Sao_Paulo; UTC when left out

  -h, --help
  -V, --version
";

/// What was asked for.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Asked {
    Help,
    Version,
    Run(Args),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Args {
    pub address: String,
    pub login_url: Option<String>,
    pub browser: bool,
    /// The certificates to trust besides this machine's.
    pub ca_file: Option<PathBuf>,
    pub plaintext: Plaintext,
    pub zone: Zone,
    /// The choices made here, with the name of the option each takes.
    pub choices: Vec<(Choice, String)>,
}

/// Reads the arguments, the name of the program left out.
pub(crate) fn read(arguments: impl IntoIterator<Item = OsString>) -> Result<Asked, lexopt::Error> {
    let mut parser = lexopt::Parser::from_args(arguments);
    let mut address = None;
    let mut args = Args {
        address: String::new(),
        login_url: None,
        browser: true,
        ca_file: None,
        plaintext: Plaintext::ThisMachine,
        zone: Zone::default(),
        choices: Vec::new(),
    };
    while let Some(argument) = parser.next()? {
        match argument {
            Short('h') | Long("help") => return Ok(Asked::Help),
            Short('V') | Long("version") => return Ok(Asked::Version),
            Long("no-browser") => args.browser = false,
            Long("login-url") => args.login_url = Some(parser.value()?.string()?),
            Long("ca-file") => args.ca_file = Some(parser.value()?.into()),
            Long("allow-plaintext") => args.plaintext = Plaintext::Anywhere,
            Long("timezone") => {
                let name = parser.value()?.string()?;
                args.zone = Zone::named(&name).ok_or_else(|| {
                    format!(
                        "--timezone takes a name of the time zone database, as in America/Sao_Paulo, and not {name:?}"
                    )
                })?;
            }
            Long("no-mouse") => args.choices.push((Choice::Mouse, "off".to_owned())),
            Value(value) if address.is_none() => address = Some(value.string()?),
            Long(name) => {
                let Some(choice) = Choice::ALL.into_iter().find(|choice| choice.name() == name) else {
                    return Err(argument.unexpected());
                };
                let value = parser.value()?.string()?;
                let options = choice.options();
                if !options.contains(&value.as_str()) {
                    return Err(format!("--{} is one of {}", choice.name(), options.join(", ")).into());
                }
                args.choices.push((choice, value));
            }
            other => return Err(other.unexpected()),
        }
    }
    args.address = address.unwrap_or_else(|| HERE.to_owned());
    Ok(Asked::Run(args))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(arguments: &str) -> Result<Asked, String> {
        read(arguments.split_whitespace().map(OsString::from)).map_err(|error| error.to_string())
    }

    fn args(arguments: &str) -> Args {
        let Ok(Asked::Run(args)) = asked(arguments) else { panic!("{arguments} does not run") };
        args
    }

    #[test]
    fn with_nothing_said_it_is_the_node_of_this_machine() {
        let args = args("");
        assert_eq!((args.address.as_str(), args.browser, args.plaintext), (HERE, true, Plaintext::ThisMachine));
    }

    #[test]
    fn every_option_of_the_help_is_taken() {
        let args = args("--no-browser --login-url https://b --allow-plaintext https://a --glyphs=ascii --no-mouse");
        assert_eq!((args.address.as_str(), args.login_url.as_deref()), ("https://a", Some("https://b")));
        assert_eq!((args.browser, args.plaintext), (false, Plaintext::Anywhere));
        assert_eq!(args.choices, [(Choice::Glyphs, "ascii".to_owned()), (Choice::Mouse, "off".to_owned())]);
        let ca_file = self::args("--ca-file /etc/ca.pem https://a").ca_file;
        assert_eq!((ca_file, args.ca_file), (Some(PathBuf::from("/etc/ca.pem")), None));
        for choice in Choice::ALL {
            assert!(HELP.contains(&format!("--{}", choice.name())), "{choice:?} is not in the help");
            for option in choice.options() {
                assert!(HELP.contains(option), "{option} is not in the help");
                assert!(asked(&format!("--{} {option}", choice.name())).is_ok());
            }
        }
        assert_eq!(asked("-h"), Ok(Asked::Help));
        assert_eq!(asked("--version"), Ok(Asked::Version));
    }

    #[test]
    fn times_are_where_the_operator_says_and_in_utc_otherwise() {
        assert_eq!(args("").zone, Zone::default());
        assert_eq!(args("--timezone America/Sao_Paulo").zone.name(), "America/Sao_Paulo");
        assert!(HELP.contains("--timezone"));
    }

    #[test]
    fn what_is_not_an_option_is_refused_and_a_secret_has_none() {
        for wrong in ["--token abc", "--password abc", "-u ana", "a b", "--login-url", "--ca-file"] {
            assert!(asked(wrong).is_err(), "{wrong}");
        }
        for wrong in ["local", "Mars/Base"] {
            let error = asked(&format!("--timezone {wrong}")).unwrap_err();
            assert!(error.contains("time zone database") && error.contains(wrong), "{error}");
        }
        assert_eq!(asked("--color mauve"), Err("--color is one of auto, truecolor, 256, 16, none".to_owned()));
    }
}
