use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use std::sync::Arc;
use twilight_model::application::command::{CommandOptionChoice, CommandOptionChoiceValue};
use twilight_model::application::interaction::application_command::{
    CommandDataOption, CommandOptionValue,
};
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::channel::message::MessageFlags;
use twilight_model::guild::Permissions;
use twilight_model::http::interaction::{
    InteractionResponse, InteractionResponseData, InteractionResponseType,
};
use twilight_model::id::Id;
use twilight_model::id::marker::GuildMarker;

/// Handles the /remove slash command.
pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .create_response(
            interaction.id,
            &interaction.token,
            &InteractionResponse {
                kind: InteractionResponseType::DeferredChannelMessageWithSource,
                data: Some(InteractionResponseData {
                    flags: Some(MessageFlags::EPHEMERAL),
                    ..Default::default()
                }),
            },
        )
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to acknowledge interaction"))?;

    let guild_id = interaction
        .guild_id
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Command must be used in a guild"))?;

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let subcommand = data
        .options
        .iter()
        .find(|opt| matches!(opt.value, CommandOptionValue::SubCommand(_)));

    match subcommand {
        Some(CommandDataOption {
            name,
            value: CommandOptionValue::SubCommand(opts),
            ..
        }) => match name.as_str() {
            "wisdom" => handle_wisdom(ctx, &interaction, guild_id, opts).await?,
            "quote" => handle_quote(ctx, &interaction, guild_id, opts).await?,
            _ => {
                ctx.handle_error(&interaction, "Unknown subcommand").await?;
            }
        },
        _ => {
            ctx.handle_error(&interaction, "Missing subcommand").await?;
        }
    }

    Ok(())
}

async fn handle_wisdom(
    ctx: Arc<BotContext>,
    interaction: &Interaction,
    guild_id: Id<GuildMarker>,
    options: &[CommandDataOption],
) -> Result<()> {
    let phrase = match options
        .iter()
        .find(|opt| opt.name == "phrase")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::String(s) => Some(s.as_str()),
            _ => None,
        }) {
        Some(p) => p,
        None => {
            return ctx
                .handle_error(interaction, "Missing required option 'phrase'")
                .await;
        }
    };

    let wisdom = sqlx::query!(
        r#"SELECT user_id FROM wisdom WHERE guild_id = $1 AND phrase = $2 LIMIT 1"#,
        guild_id.get() as i64,
        phrase
    )
    .fetch_optional(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error while checking wisdom ownership",
        )
    })?;

    let entry = match wisdom {
        Some(w) => w,
        None => {
            return send_response(&ctx, interaction, "Wisdom not found.").await;
        }
    };

    if !has_permission(interaction, entry.user_id) {
        return send_response(
            &ctx,
            interaction,
            "You do not have permission to remove this wisdom. You must be the owner or an administrator.",
        )
        .await;
    }

    sqlx::query!(
        r#"DELETE FROM wisdom WHERE guild_id = $1 AND phrase = $2"#,
        guild_id.get() as i64,
        phrase
    )
    .execute(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing wisdom"))?;

    send_response(&ctx, interaction, "Wisdom removed successfully.").await
}

async fn handle_quote(
    ctx: Arc<BotContext>,
    interaction: &Interaction,
    guild_id: Id<GuildMarker>,
    options: &[CommandDataOption],
) -> Result<()> {
    let name_or_url = match options
        .iter()
        .find(|opt| opt.name == "name")
        .and_then(|opt| match &opt.value {
            CommandOptionValue::String(s) => Some(s.as_str()),
            _ => None,
        }) {
        Some(n) => n,
        None => {
            return ctx
                .handle_error(interaction, "Missing required option 'name'")
                .await;
        }
    };

    let quote = sqlx::query!(
        r#"SELECT user_id, url FROM "quote" WHERE guild_id = $1 AND (name = $2 OR url = $2) LIMIT 1"#,
        guild_id.get() as i64,
        name_or_url
    )
    .fetch_optional(&ctx.db)
    .await
    .or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            "Database error while checking quote ownership",
        )
    })?;

    let entry = match quote {
        Some(q) => q,
        None => {
            return send_response(&ctx, interaction, "Quote not found.").await;
        }
    };

    if !has_permission(interaction, entry.user_id) {
        return send_response(
            &ctx,
            interaction,
            "You do not have permission to remove this quote. You must be the owner or an administrator.",
        )
        .await;
    }

    sqlx::query!(
        r#"DELETE FROM "quote" WHERE guild_id = $1 AND url = $2"#,
        guild_id.get() as i64,
        entry.url
    )
    .execute(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing quote"))?;

    // Attempt to remove the associated audio file if it exists.
    let path = format!("./quotes/{}", entry.url);
    let _ = tokio::fs::remove_file(path).await;

    send_response(&ctx, interaction, "Quote removed successfully.").await
}

fn has_permission(interaction: &Interaction, owner_id: i64) -> bool {
    let user_id = interaction
        .member
        .as_ref()
        .and_then(|m| m.user.as_ref())
        .or(interaction.user.as_ref())
        .map(|u| u.id);

    // Permission check: User must be the author or have Administrator permissions.
    if let Some(uid) = user_id {
        if uid.get() as i64 == owner_id {
            return true;
        }
    }

    if let Some(member) = &interaction.member {
        if let Some(permissions) = member.permissions {
            if permissions.contains(Permissions::ADMINISTRATOR) {
                return true;
            }
        }
    }

    false
}

async fn send_response(ctx: &BotContext, interaction: &Interaction, content: &str) -> Result<()> {
    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some(content))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send command response"))?;

    Ok(())
}

/// Handles autocomplete suggestions for the /remove command.
pub async fn handle_autocomplete(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let guild_id = interaction.guild_id.ok_or_raise(|| {
        AppError::new(ErrorKind::Discord, "Autocomplete only available in guilds")
    })?;

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let subcommand = data
        .options
        .iter()
        .find(|opt| matches!(opt.value, CommandOptionValue::SubCommand(_)));

    let (sub_name, sub_opts) = match subcommand {
        Some(CommandDataOption {
            name,
            value: CommandOptionValue::SubCommand(opts),
            ..
        }) => (name.as_str(), opts),
        _ => return Ok(()),
    };

    let focused_option = sub_opts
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

    let choices = match sub_name {
        "wisdom" => {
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

            wisdom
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
                .collect::<Vec<_>>()
        }
        "quote" => {
            let quotes = sqlx::query!(
                r#"SELECT name, url FROM "quote" WHERE guild_id = $1 AND name ILIKE $2 LIMIT 25"#,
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

            quotes
                .into_iter()
                .map(|q| CommandOptionChoice {
                    name: q.name.clone(),
                    name_localizations: None,
                    value: CommandOptionChoiceValue::String(q.url),
                })
                .collect::<Vec<_>>()
        }
        _ => return Ok(()),
    };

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
