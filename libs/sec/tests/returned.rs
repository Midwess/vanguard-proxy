use futures_lite::future::block_on;
use sec::{Components, Error, Orchestrator, Read, ReturnValue, Returned, World, orchestrator};
use std::{io, num::ParseIntError};

#[derive(PartialEq)]
enum Event {
    Parse,
    Read,
}

#[derive(Debug, PartialEq)]
struct Port(u16);

impl ReturnValue for Port {
    type Error = ParseIntError;
}

async fn parse_port(input: Read<'_, &'static str>) -> Result<Port, ParseIntError> {
    Ok(Port(input.parse()?))
}

#[test]
fn typed_handler_preserves_value_and_error() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! { on Event::Parse { async parse_port; } })?;
    let world = World::default();
    let mut components = Components::default();
    components.insert_bundle(("8000", Returned::<Port>::default()));

    block_on(schedule.dispatch(&Event::Parse, &mut components, &world))?;
    assert_eq!(
        components.write::<Returned<Port>>()?.take(),
        Some(Ok(Port(8000)))
    );

    components.insert("invalid");
    block_on(schedule.dispatch(&Event::Parse, &mut components, &world))?;
    assert_eq!(
        components.write::<Returned<Port>>()?.take(),
        Some("invalid".parse::<u16>().map(Port)),
    );
    Ok(())
}

#[test]
fn duplicate_return_keeps_the_first_result() -> sec::Result<()> {
    async fn first() -> Result<Port, ParseIntError> {
        Ok(Port(8000))
    }

    async fn second() -> Result<Port, ParseIntError> {
        Ok(Port(8001))
    }

    let schedule =
        Orchestrator::new(orchestrator! { on Event::Parse { async first; async second; } })?;
    let mut components = Components::default();
    components.insert(Returned::<Port>::default());
    let result = block_on(schedule.dispatch(&Event::Parse, &mut components, &World::default()));
    assert!(matches!(result, Err(Error::DuplicateReturn)));
    assert_eq!(
        components.write::<Returned<Port>>()?.take(),
        Some(Ok(Port(8000)))
    );
    Ok(())
}

#[test]
fn ordinary_handler_propagates_io_with_question_mark() -> sec::Result<()> {
    fn read_input() -> io::Result<()> {
        Err(io::ErrorKind::UnexpectedEof.into())
    }

    async fn handler() -> sec::Result<()> {
        read_input()?;
        Ok(())
    }

    let schedule = Orchestrator::new(orchestrator! { on Event::Read { async handler; } })?;
    let result =
        block_on(schedule.dispatch(&Event::Read, &mut Components::default(), &World::default()));
    assert!(
        matches!(result, Err(Error::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof)
    );
    Ok(())
}
