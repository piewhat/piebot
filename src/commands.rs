mod add;
mod image;
mod leave;
mod pause;
mod ping;
mod play;
mod quote;
mod remove;
mod skip;
mod stop;
mod volume;
mod wisdom;

use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::ResultExt;
use std::sync::Arc;
use tracing::{debug, error};
use twilight_model::application::command::CommandType;
use twilight_model::application::interaction::{Interaction, InteractionData, InteractionType};
use twilight_model::id::Id;
use twilight_model::id::marker::ApplicationMarker;
use twilight_util::builder::command::{
    AttachmentBuilder, CommandBuilder, IntegerBuilder, StringBuilder, SubCommandBuilder,
    UserBuilder,
};

/// Entry point for all interaction events.
pub async fn handle_interaction(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let interaction_id = interaction.id;
    let result = match interaction.kind {
        InteractionType::ApplicationCommand => handle_command(ctx, interaction).await,
        InteractionType::ApplicationCommandAutocomplete => {
            handle_autocomplete(ctx, interaction).await
        }
        InteractionType::MessageComponent => handle_component(ctx, interaction).await,
        InteractionType::ModalSubmit => handle_modal(ctx, interaction).await,
        _ => Ok(()),
    };

    if let Err(err) = result {
        error!(?interaction_id, %err, "Failed to handle interaction");
    }

    Ok(())
}

/// Registers slash commands with Discord.
pub async fn register_commands(
    ctx: Arc<BotContext>,
    application_id: Id<ApplicationMarker>,
) -> Result<()> {
    let commands = &[
        CommandBuilder::new("ping", "Get a pong!", CommandType::ChatInput).build(),
        CommandBuilder::new(
            "image",
            "Search for an image on the internet",
            CommandType::ChatInput,
        )
        .option(StringBuilder::new("query", "The search query").required(true))
        .build(),
        CommandBuilder::new(
            "play",
            "Play music from a search, URL or file upload",
            CommandType::ChatInput,
        )
        .option(StringBuilder::new("query", "The search query or URL"))
        .option(AttachmentBuilder::new("file", "The audio file to play"))
        .build(),
        CommandBuilder::new(
            "stop",
            "Stop the current song and clear the player",
            CommandType::ChatInput,
        )
        .build(),
        CommandBuilder::new(
            "leave",
            "Disconnect the bot from the voice channel",
            CommandType::ChatInput,
        )
        .build(),
        CommandBuilder::new(
            "pause",
            "Pause or resume music playback",
            CommandType::ChatInput,
        )
        .build(),
        CommandBuilder::new("skip", "Skip the current song", CommandType::ChatInput).build(),
        CommandBuilder::new("volume", "Set the player volume", CommandType::ChatInput)
            .option(IntegerBuilder::new("volume", "The volume level"))
            .build(),
        CommandBuilder::new(
            "quote",
            "Play a random or specific quote",
            CommandType::ChatInput,
        )
        .option(StringBuilder::new("name", "The name of the quote").autocomplete(true))
        .build(),
        CommandBuilder::new(
            "wisdom",
            "Get a random or specific piece of wisdom",
            CommandType::ChatInput,
        )
        .option(StringBuilder::new("query", "Search for a phrase").autocomplete(true))
        .option(UserBuilder::new("user", "Filter by user"))
        .build(),
        CommandBuilder::new(
            "add",
            "Add a new entry to the database",
            CommandType::ChatInput,
        )
        .option(SubCommandBuilder::new(
            "wisdom",
            "Add a new piece of wisdom",
        ))
        .option(
            SubCommandBuilder::new("quote", "Add a new audio quote")
                .option(StringBuilder::new("name", "The name of the quote").required(true))
                .option(AttachmentBuilder::new("url", "The audio file").required(true)),
        )
        .build(),
        CommandBuilder::new(
            "remove",
            "Remove an entry from the database",
            CommandType::ChatInput,
        )
        .option(
            SubCommandBuilder::new("wisdom", "Remove a piece of wisdom").option(
                StringBuilder::new("phrase", "The phrase to remove")
                    .required(true)
                    .autocomplete(true),
            ),
        )
        .option(
            SubCommandBuilder::new("quote", "Remove an audio quote").option(
                StringBuilder::new("name", "The name of the quote")
                    .required(true)
                    .autocomplete(true),
            ),
        )
        .build(),
    ];

    let _ = ctx
        .http
        .interaction(application_id)
        .set_global_commands(commands)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to register global commands"))?;

    Ok(())
}

async fn handle_command(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let name = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data.name.clone(),
        _ => return Ok(()),
    };

    debug!("Handling slash command: {}", name);

    match name.as_str() {
        "ping" => ping::handle(ctx, interaction).await?,
        "image" => image::handle(ctx, interaction).await?,
        "play" => play::handle(ctx, interaction).await?,
        "stop" => stop::handle(ctx, interaction).await?,
        "leave" => leave::handle(ctx, interaction).await?,
        "pause" => pause::handle(ctx, interaction).await?,
        "skip" => skip::handle(ctx, interaction).await?,
        "volume" => volume::handle(ctx, interaction).await?,
        "quote" => quote::handle(ctx, interaction).await?,
        "wisdom" => wisdom::handle(ctx, interaction).await?,
        "add" => add::handle(ctx, interaction).await?,
        "remove" => remove::handle(ctx, interaction).await?,
        _ => {}
    }

    Ok(())
}

async fn handle_autocomplete(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let name = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data.name.as_str(),
        _ => return Ok(()),
    };

    match name {
        "quote" => quote::handle_autocomplete(ctx, interaction).await?,
        "wisdom" => wisdom::handle_autocomplete(ctx, interaction).await?,
        "remove" => remove::handle_autocomplete(ctx, interaction).await?,
        _ => {}
    }

    Ok(())
}

async fn handle_component(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    add::handle_component(ctx, interaction).await?;

    Ok(())
}

async fn handle_modal(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    add::handle_modal(ctx, interaction).await?;

    Ok(())
}
