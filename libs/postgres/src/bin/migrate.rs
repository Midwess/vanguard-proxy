#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    vanguard_postgres::migration_command::run(std::env::args_os().skip(1)).await
}
