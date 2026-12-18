//! Command-line client for the Foundry HTTP API.

use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use foundry_sdk::Client;
use foundry_snapshot::{AclRole, GranteeType};
use foundry_workflow::Workflow;
use serde_json::Value;

#[derive(Parser, Debug)]
#[command(name = "foundry-cli", about = "CLI for Agent Foundry (Rust)")]
struct Cli {
    #[arg(long, env = "FOUNDRY_SERVER", default_value = "http://localhost:8080")]
    server: String,
    #[arg(long, env = "FOUNDRY_TOKEN")]
    token: Option<String>,
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    Health,
    Whoami,
    Ingot {
        #[command(subcommand)]
        sub: IngotCmd,
    },
    Workflow {
        #[command(subcommand)]
        sub: WorkflowCmd,
    },
    Schedule {
        #[command(subcommand)]
        sub: ScheduleCmd,
    },
    Share {
        #[arg(long)]
        resource: String,
        #[arg(long)]
        user: Option<String>,
        #[arg(long)]
        group: Option<String>,
        #[arg(long, default_value = "invoker")]
        role: String,
    },
    Groups,
    HostFns,
    Workspace {
        #[command(subcommand)]
        sub: WorkspaceCmd,
    },
    Preview {
        #[command(subcommand)]
        sub: PreviewCmd,
    },
}

#[derive(Subcommand, Debug)]
enum IngotCmd {
    Push {
        #[arg(long)]
        name: String,
        #[arg(long)]
        wasm: PathBuf,
        #[arg(long, default_value = "wasm")]
        language: String,
    },
    List,
    Get {
        name: String,
    },
    Delete {
        name: String,
    },
    Invoke {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "{}")]
        data: String,
    },
}

#[derive(Subcommand, Debug)]
enum WorkflowCmd {
    Create {
        #[arg(long)]
        file: PathBuf,
    },
    List,
    Get {
        name: String,
    },
    Delete {
        name: String,
    },
    Run {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "{}")]
        data: String,
        #[arg(long)]
        wait: bool,
    },
    Runs {
        name: String,
    },
}

#[derive(Subcommand, Debug)]
enum ScheduleCmd {
    List,
    Create {
        #[arg(long)]
        file: PathBuf,
    },
    Delete {
        id: String,
    },
}

#[derive(Subcommand, Debug)]
enum WorkspaceCmd {
    List,
    Create { display: String },
}

#[derive(Subcommand, Debug)]
enum PreviewCmd {
    PutApp {
        app: String,
        #[arg(long, default_value = "")]
        template: String,
    },
    PutSource {
        app: String,
        path: String,
        file: PathBuf,
    },
    Errors {
        app: String,
    },
    Publish {
        app: String,
    },
    Publishes {
        app: String,
    },
    Rollback {
        app: String,
        #[arg(value_parser = clap::value_parser!(i32).range(1..))]
        to_version: i32,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let mut client = Client::new(cli.server);
    if let Some(tok) = cli.token {
        client = client.with_bearer_token(tok);
    }

    match cli.cmd {
        Command::Health => {
            println!("{}", serde_json::to_string_pretty(&client.health().await?)?);
        }
        Command::Whoami => {
            println!("{}", serde_json::to_string_pretty(&client.whoami().await?)?);
        }
        Command::Ingot { sub } => match sub {
            IngotCmd::Push {
                name,
                wasm,
                language,
            } => {
                let bytes = std::fs::read(&wasm)?;
                let res = client.push_ingot(&name, &bytes, &language, None).await?;
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
            IngotCmd::List => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.list_ingots().await?)?
                );
            }
            IngotCmd::Get { name } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.get_ingot(&name).await?)?
                );
            }
            IngotCmd::Delete { name } => {
                client.delete_ingot(&name).await?;
                println!("deleted ingot {name}");
            }
            IngotCmd::Invoke { name, data } => {
                let out = client.invoke_ingot(&name, data.as_bytes()).await?;
                println!("{}", String::from_utf8_lossy(&out));
            }
        },
        Command::Workflow { sub } => match sub {
            WorkflowCmd::Create { file } => {
                let raw = std::fs::read_to_string(&file)?;
                let wf: Workflow = serde_json::from_str(&raw)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.create_workflow(&wf).await?)?
                );
            }
            WorkflowCmd::List => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.list_workflows().await?)?
                );
            }
            WorkflowCmd::Get { name } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.get_workflow(&name).await?)?
                );
            }
            WorkflowCmd::Delete { name } => {
                client.delete_workflow(&name).await?;
                println!("deleted workflow {name}");
            }
            WorkflowCmd::Run { name, data, wait } => {
                let input: Value = serde_json::from_str(&data)?;
                let receipt = client.run_workflow(&name, input).await?;
                if !wait {
                    println!("{}", serde_json::to_string_pretty(&receipt)?);
                    return Ok(());
                }
                eprintln!("started workflow run: {}", receipt.id);
                let run = client
                    .wait_for_run(
                        &name,
                        &receipt.id,
                        Duration::from_millis(200),
                        Duration::from_secs(60),
                    )
                    .await?;
                println!("{}", serde_json::to_string_pretty(&run)?);
                if matches!(run.status.as_str(), "failed" | "cancelled") {
                    return Err(format!(
                        "workflow run {} finished with status {}",
                        run.id, run.status
                    )
                    .into());
                }
            }
            WorkflowCmd::Runs { name } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.list_runs(&name).await?)?
                );
            }
        },
        Command::Schedule { sub } => match sub {
            ScheduleCmd::List => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.list_schedules().await?)?
                );
            }
            ScheduleCmd::Create { file } => {
                let v: Value = serde_json::from_str(&std::fs::read_to_string(file)?)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.create_schedule(v).await?)?
                );
            }
            ScheduleCmd::Delete { id } => {
                client.delete_schedule(&id).await?;
                println!("deleted schedule {id}");
            }
        },
        Command::Share {
            resource,
            user,
            group,
            role,
        } => {
            let (gt, gid) = if let Some(u) = user {
                (GranteeType::User, u)
            } else if let Some(g) = group {
                (GranteeType::Group, g)
            } else {
                return Err("provide --user or --group".into());
            };
            let role = match role.as_str() {
                "owner" => AclRole::Owner,
                "editor" => AclRole::Editor,
                "invoker" => AclRole::Invoker,
                "viewer" => AclRole::Viewer,
                other => return Err(format!("unknown role {other}").into()),
            };
            let res = client.grant(&resource, gt, &gid, role).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Command::Groups => {
            println!(
                "{}",
                serde_json::to_string_pretty(&client.list_groups().await?)?
            );
        }
        Command::HostFns => {
            println!(
                "{}",
                serde_json::to_string_pretty(&client.host_fns().await?)?
            );
        }
        Command::Workspace { sub } => match sub {
            WorkspaceCmd::List => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.list_workspaces().await?)?
                );
            }
            WorkspaceCmd::Create { display } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.create_workspace(&display).await?)?
                );
            }
        },
        Command::Preview { sub } => match sub {
            PreviewCmd::PutApp { app, template } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.preview_put_app(&app, &template).await?)?
                );
            }
            PreviewCmd::PutSource { app, path, file } => {
                let src = std::fs::read_to_string(file)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &client.preview_put_source(&app, &path, &src).await?
                    )?
                );
            }
            PreviewCmd::Errors { app } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.preview_errors(&app).await?)?
                );
            }
            PreviewCmd::Publishes { app } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.preview_publishes(&app).await?)?
                );
            }
            PreviewCmd::Rollback { app, to_version } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &client.preview_rollback(&app, to_version).await?
                    )?
                );
            }
            PreviewCmd::Publish { app } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&client.preview_publish(&app).await?)?
                );
            }
        },
    }
    Ok(())
}
