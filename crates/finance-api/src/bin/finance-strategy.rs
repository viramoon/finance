use finance_api::paper_strategies;
use finance_api::strategy_bundle::{
    InputFormat, MAX_BYTES, MemoryBindings, SqliteBindings, VersionBindings, bundle_schema,
    compile, compile_legacy_sma, compile_paper, compile_paper_sma, component_registry,
    example_catalog,
};
use serde::Serialize;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;

#[path = "finance-strategy/indicator_stream.rs"]
mod indicator_stream;

const USAGE: &str = "usage: finance-strategy schema | registry | compile [--format yaml|json] [--bindings SQLITE] <FILE|->\n       finance-strategy compile-legacy-sma <INSTRUMENT> <FAST_PERIOD> <SLOW_PERIOD> <SHARES>\n       finance-strategy compile-paper-sma <INSTRUMENT> <FAST_PERIOD> <SLOW_PERIOD> <SHARES>\n       finance-strategy evaluate-indicators\n       finance-strategy {compile-paper|register-paper} [--format yaml|json] <FILE|->\n       finance-strategy paper-list | paper-get <ID> <VERSION>\n       finance-strategy paper-bind < BINDING.json\n       finance-strategy paper-index <SYMBOL> <END_NS> < RADAR.yaml";

fn main() -> ExitCode {
    match run(std::env::args_os().skip(1).collect()) {
        Ok(status) => status,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<OsString>) -> Result<ExitCode, &'static str> {
    match args.as_slice() {
        [command] if command == "schema" => json_line(io::stdout().lock(), &bundle_schema())?,
        [command] if command == "registry" => {
            json_line(io::stdout().lock(), &component_registry())?
        }
        [command] if command == "evaluate-indicators" => {
            #[cfg(target_os = "linux")]
            indicator_stream::bind_parent_lifetime()?;
            indicator_stream::run(io::stdin().lock(), io::stdout().lock())?
        }
        [command] if command == "--help" || command == "-h" => println!("{USAGE}"),
        [command, args @ ..] if command == "compile" => return compile_file(args, false, false),
        [command, args @ ..] if command == "compile-paper" || command == "register-paper" => {
            return compile_file(args, true, command == "register-paper");
        }
        [command] if command == "paper-list" => {
            let list = paper_strategies::index(&data_root()?).map_err(library_error)?;
            json_line(io::stdout().lock(), &list)?;
        }
        [command] if command == "paper-bind" => {
            let mut bytes = Vec::new();
            io::stdin()
                .lock()
                .take(4097)
                .read_to_end(&mut bytes)
                .map_err(|_| "invalid_paper_binding")?;
            let plan = finance_api::strategy_bundle::bind_paper(&data_root()?, &bytes)?;
            json_line(io::stdout().lock(), &plan)?;
        }
        [command, symbol, end] if command == "paper-index" => {
            let mut bytes = Vec::new();
            let unavailable = "paper_reference_unavailable";
            io::stdin()
                .lock()
                .take(65537)
                .read_to_end(&mut bytes)
                .map_err(|_| unavailable)?;
            let bar = finance_api::radar::paper_index(
                &data_root()?,
                &bytes,
                symbol.to_str().ok_or(USAGE)?,
                end.to_str().and_then(|v| v.parse().ok()).ok_or(USAGE)?,
            )
            .map_err(|_| unavailable)?;
            json_line(io::stdout().lock(), &bar)?;
        }
        [command, id, version] if command == "paper-get" => {
            let plan = paper_strategies::get_version(
                &data_root()?,
                id.to_str().ok_or(USAGE)?,
                version.to_str().ok_or(USAGE)?,
            )
            .map_err(library_error)?;
            json_line(io::stdout().lock(), &plan)?;
        }
        [command, instrument, fast, slow, shares]
            if command == "compile-legacy-sma" || command == "compile-paper-sma" =>
        {
            let parse = |value: &OsString| {
                value
                    .to_str()
                    .and_then(|text| text.parse().ok())
                    .ok_or("SMA periods and shares must be integers.")
            };
            let compiler = if command == "compile-paper-sma" {
                compile_paper_sma
            } else {
                compile_legacy_sma
            };
            let plan = compiler(
                instrument.to_str().ok_or("Choose a valid instrument ID.")?,
                parse(fast)?,
                parse(slow)?,
                parse(shares)?,
            )?;
            json_line(io::stdout().lock(), &plan)?;
        }
        _ => return Err(USAGE),
    }
    Ok(ExitCode::SUCCESS)
}

fn library_error(e: paper_strategies::LibraryError) -> &'static str {
    use paper_strategies::LibraryError;
    match e {
        LibraryError::Conflict => "paper_version_conflict",
        LibraryError::Missing => "paper_version_missing",
        LibraryError::Full => "paper_library_full",
        LibraryError::Storage => "paper_storage",
    }
}

fn data_root() -> Result<PathBuf, &'static str> {
    let root = std::env::var_os("FERTILE_DATA_ROOT")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute() && p.is_dir() && p.canonicalize().as_ref().ok() == Some(p));
    root.ok_or("invalid_data_root")
}

fn compile_file(args: &[OsString], paper: bool, register: bool) -> Result<ExitCode, &'static str> {
    let mut args = args.iter();
    let mut input = None;
    let mut format = None;
    let mut bindings = None;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--format") if format.is_none() => {
                format = Some(match args.next().and_then(|value| value.to_str()) {
                    Some("json") => InputFormat::Json,
                    Some("yaml") => InputFormat::Yaml,
                    _ => return Err(USAGE),
                });
            }
            Some("--bindings") if !paper && bindings.is_none() => {
                bindings = Some(PathBuf::from(args.next().ok_or(USAGE)?));
            }
            Some(arg) if arg.starts_with('-') && arg != "-" => return Err(USAGE),
            _ if input.is_none() => input = Some(PathBuf::from(arg)),
            _ => return Err(USAGE),
        }
    }
    let input = input.ok_or(USAGE)?;
    let format = format.unwrap_or_else(|| match input.extension().and_then(|ext| ext.to_str()) {
        Some("json") => InputFormat::Json,
        _ => InputFormat::Yaml,
    });
    let mut bytes = Vec::new();
    let limit = MAX_BYTES as u64 + 1;
    let read = if input.as_os_str() == "-" {
        io::stdin().lock().take(limit).read_to_end(&mut bytes)
    } else {
        File::open(input)
            .map_err(|_| "Could not open the strategy input file.")?
            .take(limit)
            .read_to_end(&mut bytes)
    };
    read.map_err(|_| "Could not read the strategy input.")?;
    if paper {
        let plan = match compile_paper(&bytes, format) {
            Ok(plan) => plan,
            Err(diagnostic) => {
                json_line(io::stderr().lock(), &diagnostic)?;
                return Ok(ExitCode::from(2));
            }
        };
        if register {
            let version = paper_strategies::store(&data_root()?, plan).map_err(library_error)?;
            json_line(io::stdout().lock(), &version)?;
        } else {
            json_line(io::stdout().lock(), &plan)?;
        }
        return Ok(ExitCode::SUCCESS);
    }
    let mut bindings: Box<dyn VersionBindings> = match bindings {
        Some(path) => Box::new(
            SqliteBindings::open(&path).map_err(|_| "Could not open the version binding store.")?,
        ),
        None => Box::<MemoryBindings>::default(),
    };
    match compile(&bytes, format, &example_catalog(), bindings.as_mut()) {
        Ok(plan) => {
            json_line(io::stdout().lock(), &plan)?;
            Ok(ExitCode::SUCCESS)
        }
        Err(diagnostic) => {
            json_line(io::stderr().lock(), &diagnostic)?;
            Ok(ExitCode::from(2))
        }
    }
}

fn json_line(mut output: impl Write, value: &impl Serialize) -> Result<(), &'static str> {
    const WRITE_FAILED: &str = "Could not write JSON output.";
    serde_json::to_writer_pretty(&mut output, value).map_err(|_| WRITE_FAILED)?;
    writeln!(output).map_err(|_| WRITE_FAILED)
}
