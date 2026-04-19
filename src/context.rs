use crate::error::Result;
use dashmap::DashMap;
use sqlx::PgPool;
use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};
use twilight_cache_inmemory::InMemoryCache;
use twilight_gateway::MessageSender;
use twilight_http::Client;
use twilight_lavalink::Lavalink;
use twilight_lavalink::model::incoming::Track;
use twilight_model::application::interaction::Interaction;
use twilight_model::channel::message::MessageFlags;
use twilight_model::http::interaction::{InteractionResponse, InteractionResponseType};
use twilight_model::id::Id;
use twilight_model::id::marker::{ApplicationMarker, GuildMarker, MessageMarker};
use twilight_util::builder::InteractionResponseDataBuilder;

/// Information about a message that has been posted to the starboard.
#[derive(Debug, Clone, Copy)]
pub struct StarboardEntry {
    /// The ID of the message that was posted to the starboard channel.
    pub starboard_message_id: Id<MessageMarker>,
}

/// Shared application state.
pub struct BotContext {
    /// In-memory cache for Discord resources.
    pub cache: InMemoryCache,
    /// HTTP client for interacting with Discord API.
    pub http: Client,
    /// HTTP client for sending requests to Lavalink.
    pub reqwest: reqwest::Client,
    /// Handle to send messages to the gateway.
    pub gateway: OnceLock<MessageSender>,
    /// Token used for gateway and HTTP requests.
    pub token: String,
    /// The application ID of the bot.
    pub application_id: Id<ApplicationMarker>,
    /// Lavalink client for music playback.
    pub lavalink: Arc<Lavalink>,
    /// Music queues for each guild.
    pub queues: DashMap<Id<GuildMarker>, VecDeque<Track>>,
    /// Database pool.
    pub db: PgPool,
    /// Tracking for messages posted to the starboard.
    /// Maps original message ID to starboard entry details.
    pub starboard_entries: DashMap<Id<MessageMarker>, StarboardEntry>,
}

impl BotContext {
    /// Creates a new BotContext with the provided Discord token and Lavalink client.
    pub fn new(
        token: String,
        application_id: Id<ApplicationMarker>,
        lavalink: Arc<Lavalink>,
        db: PgPool,
    ) -> Self {
        let http = Client::new(token.clone());
        let reqwest = reqwest::Client::new();
        let cache = InMemoryCache::new();
        let queues = DashMap::new();
        let starboard_entries = DashMap::new();

        Self {
            cache,
            http,
            reqwest,
            gateway: OnceLock::new(),
            token,
            application_id,
            lavalink,
            queues,
            db,
            starboard_entries,
        }
    }

    /// Sends or updates an interaction response with an error message.
    /// If a response has already been sent, it updates the response.
    /// Otherwise, it creates a new ephemeral response.
    pub async fn handle_error(&self, interaction: &Interaction, message: &str) -> Result<()> {
        let response_data = InteractionResponseDataBuilder::new()
            .content(message)
            .flags(MessageFlags::EPHEMERAL)
            .build();

        let response = InteractionResponse {
            kind: InteractionResponseType::ChannelMessageWithSource,
            data: Some(response_data),
        };

        let interaction_client = self.http.interaction(self.application_id);

        if let Err(_) = interaction_client
            .create_response(interaction.id, &interaction.token, &response)
            .await
        {
            let _ = interaction_client
                .update_response(&interaction.token)
                .content(Some(message))
                .await;
        }

        Ok(())
    }
}
