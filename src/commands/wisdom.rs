use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_model::application::command::{CommandOptionChoice, CommandOptionChoiceValue};
use twilight_model::application::interaction::application_command::CommandOptionValue;
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::http::interaction::{
    InteractionResponse, InteractionResponseData, InteractionResponseType,
};
use twilight_model::id::Id;
use twilight_model::id::marker::UserMarker;

/// Handles the /wisdom slash command.
pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .create_response(
            interaction.id,
            &interaction.token,
            &InteractionResponse {
                kind: InteractionResponseType::DeferredChannelMessageWithSource,
                data: None,
            },
        )
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to acknowledge interaction"))?;

    let guild_id = match interaction.guild_id {
        Some(id) => id,
        None => {
            return ctx
                .handle_error(&interaction, "Command must be used in a guild")
                .await;
        }
    };

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let query_opt = data
        .options
        .iter()
        .find(|opt| opt.name == "query")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::String(s) => Some(s.as_str()),
            _ => None,
        });

    let user_opt = data
        .options
        .iter()
        .find(|opt| opt.name == "user")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::User(id) => Some(*id),
            _ => None,
        });

    let wisdom: Option<(i64, String, Option<sqlx::types::time::PrimitiveDateTime>)> = match (
        query_opt, user_opt,
    ) {
        (Some(input), Some(user_id)) => {
            // Combined search: filter by both user and phrase.
            sqlx::query!(
                r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 AND user_id = $2 AND phrase ILIKE $3 LIMIT 1"#,
                guild_id.get() as i64,
                user_id.get() as i64,
                format!("%{}%", input)
            )
            .fetch_optional(&ctx.db)
            .await
            .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while fetching wisdom"))?
            .map(|r| (r.user_id, r.phrase, r.time))
        }
        (Some(input), None) => {
            // Search by phrase (case-insensitive partial match).
            sqlx::query!(
                r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 AND phrase ILIKE $2 LIMIT 1"#,
                guild_id.get() as i64,
                format!("%{}%", input)
            )
            .fetch_optional(&ctx.db)
            .await
            .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while fetching wisdom"))?
            .map(|r| (r.user_id, r.phrase, r.time))
        }
        (None, Some(user_id)) => {
            // Get a random phrase from a specific user.
            sqlx::query!(
                r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 AND user_id = $2 ORDER BY RANDOM() LIMIT 1"#,
                guild_id.get() as i64,
                user_id.get() as i64
            )
            .fetch_optional(&ctx.db)
            .await
            .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while fetching wisdom"))?
            .map(|r| (r.user_id, r.phrase, r.time))
        }
        (None, None) => {
            // Get a completely random phrase from the guild.
            sqlx::query!(
                r#"SELECT user_id, phrase, "time" FROM wisdom WHERE guild_id = $1 ORDER BY RANDOM() LIMIT 1"#,
                guild_id.get() as i64
            )
            .fetch_optional(&ctx.db)
            .await
            .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while fetching random wisdom"))?
            .map(|r| (r.user_id, r.phrase, r.time))
        }
    };

    let (user_id_raw, phrase, time) = match wisdom {
        Some(w) => w,
        None => {
            send_error_response(&ctx, &interaction, "No wisdom found for this guild.").await?;
            return Ok(());
        }
    };

    let user_id = Id::<UserMarker>::new(user_id_raw as u64);
    let username = if let Some(user) = ctx.cache.user(user_id) {
        user.name.clone()
    } else {
        match ctx.http.user(user_id).await {
            Ok(response) => match response.model().await {
                Ok(user) => user.name,
                Err(_) => format!("User {}", user_id),
            },
            Err(_) => format!("User {}", user_id),
        }
    };

    let mut content = format!("**{}**.\nAdded by {}", phrase, username);

    if let Some(t) = time {
        let ts = t.as_utc().unix_timestamp();
        content.push_str(&format!(" <t:{}:D>", ts));
    }

    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some(&content))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send command response"))?;

    Ok(())
}

async fn send_error_response(
    ctx: &BotContext,
    interaction: &Interaction,
    message: &str,
) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some(message))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send error response"))?;

    Ok(())
}

/// Handles autocomplete suggestions for the /wisdom command.
pub async fn handle_autocomplete(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let guild_id = interaction.guild_id.ok_or_raise(|| {
        AppError::new(ErrorKind::Discord, "Autocomplete only available in guilds")
    })?;

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let focused_option = data
        .options
        .iter()
        .find(|opt| matches!(opt.value, CommandOptionValue::Focused(_, _)));

    let value = focused_option
        .and_then(|opt| {
            if let CommandOptionValue::Focused(val, _) = &opt.value {
                Some(val.as_str())
            } else {
                None
            }
        })
        .unwrap_or("");

    let wisdom = sqlx::query!(
        r#"SELECT phrase FROM wisdom WHERE guild_id = $1 AND phrase ILIKE $2 LIMIT 25"#,
        guild_id.get() as i64,
        format!("{}%", value)
    )
    .fetch_all(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error during autocomplete fetch",
        )
    })?;

    let choices = wisdom
        .into_iter()
        .map(|w| {
            // Truncate along character boundaries to avoid panics on multi-byte UTF-8 sequences.
            let name = if w.phrase.chars().count() > 100 {
                w.phrase.chars().take(97).collect::<String>() + "..."
            } else {
                w.phrase.clone()
            };
            let value = if w.phrase.chars().count() > 100 {
                w.phrase.chars().take(100).collect::<String>()
            } else {
                w.phrase.clone()
            };
            CommandOptionChoice {
                name,
                name_localizations: None,
                value: CommandOptionChoiceValue::String(value),
            }
        })
        .collect::<Vec<_>>();

    let response = InteractionResponse {
        kind: InteractionResponseType::ApplicationCommandAutocompleteResult,
        data: Some(InteractionResponseData {
            choices: Some(choices),
            ..Default::default()
        }),
    };

    ctx.http
        .interaction(ctx.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send autocomplete response"))?;

    Ok(())
}
