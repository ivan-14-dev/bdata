//! BDATA REPL — a small command-line shell over the federation engine.
//!
//! Build/run:  cargo run -p bdata-core --bin bdata
//!
//! Commands:
//!   .sqlite <alias> <path>            register an SQLite source
//!   .csv|.parquet|.json|.excel <a> <path>   register a file source
//!   .postgres <alias> <conninfo...>   register a Postgres source
//!   .load <alias> <table>             materialise a table for querying
//!   .sources                          list sources and their tables
//!   .help                             show this help
//!   .quit                             exit
//! Anything else is run as federated SQL.

use std::io::{self, Write};

use bdata_core::{FederationEngine, FileConnector, PostgresConnector, SqliteConnector};

const HELP: &str = "\
Commands:
  .sqlite <alias> <path>
  .csv|.parquet|.json|.excel <alias> <path>
  .postgres <alias> <conninfo...>
  .load <alias> <table>
  .sources
  .help
  .quit
Anything else runs as SQL.";

fn print_result(cols: &[String], rows: &[Vec<String>]) {
    if cols.is_empty() {
        println!("(ok)");
        return;
    }
    println!("{}", cols.join(" | "));
    println!("{}", "-".repeat(cols.join(" | ").len()));
    for r in rows {
        println!("{}", r.join(" | "));
    }
    println!("({} rows)", rows.len());
}

fn main() -> anyhow::Result<()> {
    let mut engine = FederationEngine::new()?;
    println!("BDATA REPL — .help for commands, .quit to exit");
    let stdin = io::stdin();
    loop {
        print!("bdata> ");
        io::stdout().flush().ok();
        let mut line = String::new();
        if stdin.read_line(&mut line)? == 0 {
            break; // EOF
        }
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line == ".quit" || line == ".exit" {
            break;
        }
        if line == ".help" {
            println!("{HELP}");
            continue;
        }
        if line == ".sources" {
            for (alias, tables) in engine.sources()? {
                println!("{alias}: {}", if tables.is_empty() { "(none)".into() } else { tables.join(", ") });
            }
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let res = (|| -> anyhow::Result<bool> {
            match parts[0] {
                ".sqlite" if parts.len() == 3 => {
                    engine.add_source(parts[1], Box::new(SqliteConnector::open(parts[2])?));
                }
                ".csv" | ".parquet" | ".json" | ".excel" if parts.len() == 3 => {
                    let conn = match parts[0] {
                        ".csv" => FileConnector::csv(parts[2])?,
                        ".parquet" => FileConnector::parquet(parts[2])?,
                        ".json" => FileConnector::json(parts[2])?,
                        _ => FileConnector::excel(parts[2])?,
                    };
                    let t = conn.table_name().to_string();
                    engine.add_source(parts[1], Box::new(conn));
                    println!("source {:?} added (table {:?})", parts[1], t);
                    return Ok(true);
                }
                ".postgres" if parts.len() >= 3 => {
                    let conninfo = parts[2..].join(" ");
                    engine.add_source(parts[1], Box::new(PostgresConnector::new(&conninfo)));
                }
                ".load" if parts.len() == 3 => {
                    let view = engine.load(parts[1], parts[2])?;
                    println!("loaded as view {view:?}");
                    return Ok(true);
                }
                _ => return Ok(false), // not a known command -> treat as SQL
            }
            println!("source {:?} added", parts.get(1).unwrap_or(&""));
            Ok(true)
        })();

        match res {
            Ok(true) => {}
            Ok(false) => match engine.sql(line) {
                Ok((cols, rows)) => print_result(&cols, &rows),
                Err(e) => eprintln!("error: {e}"),
            },
            Err(e) => eprintln!("error: {e}"),
        }
    }
    Ok(())
}
