//! Command line options.

pub(crate) const USAGE: &str = "\
usage: fanring-perf-gate [--list] [--case NAME] [--repeat N] [--measure-only]

  --list          print the selected cell names and exit
  --case NAME     run the cells whose name starts with NAME
  --repeat N      measure each run N times and use the median
  --measure-only  print values without checking thresholds";

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Options {
    pub(crate) case: Option<String>,
    pub(crate) repeat: usize,
    pub(crate) measure_only: bool,
    pub(crate) list: bool,
    pub(crate) help: bool,
}

impl Options {
    pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut options = Self {
            repeat: 1,
            ..Self::default()
        };
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--case" => options.case = Some(args.next().ok_or("--case requires a name")?),
                "--repeat" => {
                    let count = args.next().ok_or("--repeat requires a count")?;
                    options.repeat = count
                        .parse()
                        .ok()
                        .filter(|&count| count > 0)
                        .ok_or_else(|| format!("invalid repeat count {count:?}"))?;
                }
                "--measure-only" => options.measure_only = true,
                "--list" => options.list = true,
                "-h" | "--help" => options.help = true,
                _ => return Err(format!("unknown option {arg:?}\n{USAGE}")),
            }
        }
        Ok(options)
    }
}
