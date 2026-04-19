use crate::context::BotContext;
use crate::error::Result;
use crate::starboard;
use std::sync::Arc;
use tracing::{error, info, warn};
use twilight_gateway::{EventTypeFlags, Intents, Shard, ShardId, StreamExt};
use twilight_model::gateway::event::Event;

/// Starts the gateway event loop for a single shard.
pub async fn run(ctx: Arc<BotContext>) -> Result<()> {
    let intents = Intents::GUILDS
        | Intents::GUILD_MESSAGES
        | Intents::MESSAGE_CONTENT
        | Intents::GUILD_VOICE_STATES
        | Intents::GUILD_MESSAGE_REACTIONS;

    let mut shard = Shard::new(ShardId::ONE, ctx.token.clone(), intents);

    let _ = ctx.gateway.set(shard.sender());

    info!(
        "Shard 0 (ID: {}) connected to Discord gateway.",
        ShardId::ONE
    );

    loop {
        let event = match shard.next_event(EventTypeFlags::all()).await {
            Some(Ok(event)) => event,
            Some(Err(err)) => {
                warn!(?err, "Error receiving gateway event");
                continue;
            }
            None => break Ok(()),
        };

        ctx.cache.update(&event);

        // Forward events to Lavalink for voice tracking sequentially.
        if let Err(err) = ctx.lavalink.process(&event).await {
            warn!(?err, "Lavalink failed to process gateway event");
        }

        // Spawn a background task to handle each event asynchronously.
        let ctx_clone = Arc::clone(&ctx);
        tokio::spawn(async move {
            if let Err(err) = handle_event(ctx_clone, event).await {
                error!(?err, "Failed to handle gateway event");
            }
        });
    }
}

async fn handle_event(ctx: Arc<BotContext>, event: Event) -> Result<()> {
    match event {
        Event::InteractionCreate(interaction) => {
            crate::commands::handle_interaction(ctx, interaction.0).await?;
        }
        Event::Ready(ready) => {
            info!(
                shard_id = ?ready.shard,
                user = ?ready.user.name,
                "Bot session established and ready."
            );
        }
        Event::MessageCreate(msg) => {
            if msg.0.content == "!register" && msg.author.id.get() == 92240576992268288 {
                info!("Registering slash commands via !register command.");
                crate::commands::register_commands(ctx.clone(), ctx.application_id).await?;
            }
        }
        Event::ReactionAdd(reaction) => {
            starboard::handle_reaction_add(ctx, *reaction).await?;
        }
        Event::ReactionRemove(reaction) => {
            starboard::handle_reaction_remove(ctx, *reaction).await?;
        }
        _ => {}
    }
    Ok(())
}
