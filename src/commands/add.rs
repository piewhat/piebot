use crate::context::BotContext;
use crate::error::{AppError, ErrorKind, Result};
use exn::{OptionExt, ResultExt};
use sqlx::types::time::PrimitiveDateTime;
use std::sync::Arc;
use twilight_model::application::interaction::application_command::{
    CommandDataOption, CommandOptionValue,
};
use twilight_model::application::interaction::modal::ModalInteractionComponent;
use twilight_model::application::interaction::{Interaction, InteractionData};
use twilight_model::channel::message::component::{
    ActionRow, Button, ButtonStyle, TextInput, TextInputStyle,
};
use twilight_model::channel::message::{Component, MessageFlags};
use twilight_model::http::interaction::{
    InteractionResponse, InteractionResponseData, InteractionResponseType,
};
use twilight_model::id::Id;
use twilight_model::id::marker::GuildMarker;
use twilight_util::builder::InteractionResponseDataBuilder;

/// Handles the /add slash command.
pub async fn handle(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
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
            "wisdom" => handle_wisdom_modal_trigger(ctx, interaction).await?,
            "quote" => {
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
                    .or_raise(|| {
                        AppError::new(ErrorKind::Discord, "Failed to acknowledge interaction")
                    })?;

                let guild_id = match interaction.guild_id {
                    Some(id) => id,
                    None => {
                        return ctx
                            .handle_error(&interaction, "Command must be used in a guild")
                            .await;
                    }
                };

                handle_quote(ctx, &interaction, guild_id, opts).await?
            }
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

async fn handle_wisdom_modal_trigger(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let components = vec![Component::ActionRow(ActionRow {
        components: vec![Component::TextInput(TextInput {
            custom_id: "wisdom_phrase".to_string(),
            label: Some("Wisdom Phrase".to_string()),
            max_length: Some(4000),
            min_length: Some(1),
            placeholder: Some("Enter your wise words...".to_string()),
            required: Some(true),
            style: TextInputStyle::Paragraph,
            value: None,
            id: None,
        })],
        id: None,
    })];
    let data = InteractionResponseDataBuilder::new()
        .custom_id("add_wisdom_modal")
        .title("Add New Wisdom")
        .components(components)
        .build();

    let response = InteractionResponse {
        kind: InteractionResponseType::Modal,
        data: Some(data),
    };

    ctx.http
        .interaction(ctx.application_id)
        .create_response(interaction.id, &interaction.token, &response)
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send wisdom modal"))?;

    Ok(())
}

/// Handles modal submissions for the /add command.
pub async fn handle_modal(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let data = match &interaction.data {
        Some(InteractionData::ModalSubmit(data)) => data,
        _ => return Ok(()),
    };

    if data.custom_id == "add_wisdom_modal" {
        let phrase = data
            .components
            .iter()
            .find_map(|row| {
                if let ModalInteractionComponent::ActionRow(row) = row {
                    row.components.iter().find_map(|comp| {
                        if let ModalInteractionComponent::TextInput(input) = comp {
                            if input.custom_id == "wisdom_phrase" {
                                return Some(input.value.clone());
                            }
                        }
                        None
                    })
                } else {
                    None
                }
            })
            .ok_or_raise(|| {
                AppError::new(ErrorKind::Discord, "Missing phrase in modal submission")
            })?;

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
            .or_raise(|| {
                AppError::new(ErrorKind::Discord, "Failed to acknowledge modal submission")
            })?;

        let guild_id = interaction
            .guild_id
            .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Modal must be used in a guild"))?;

        save_wisdom(ctx, &interaction, guild_id, phrase).await?;
    }

    Ok(())
}

async fn save_wisdom(
    ctx: Arc<BotContext>,
    interaction: &Interaction,
    guild_id: Id<GuildMarker>,
    phrase: String,
) -> Result<()> {
    let user_id = interaction
        .member
        .as_ref()
        .and_then(|m| m.user.as_ref())
        .or(interaction.user.as_ref())
        .map(|u| u.id)
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Could not determine user ID"))?;

    let now = sqlx::types::time::OffsetDateTime::now_utc();
    let time = PrimitiveDateTime::new(now.date(), now.time());

    let record = sqlx::query!(
        r#"INSERT INTO wisdom (guild_id, user_id, phrase, "time") VALUES ($1, $2, $3, $4) RETURNING phrase"#,
        guild_id.get() as i64,
        user_id.get() as i64,
        &phrase,
        time
    )
    .fetch_one(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while adding wisdom"))?;

    let components = [Component::ActionRow(ActionRow {
        components: vec![Component::Button(Button {
            custom_id: Some(format!("delete_wisdom:{}", record.phrase)),
            disabled: false,
            emoji: None,
            label: Some("Remove Wisdom".to_string()),
            style: ButtonStyle::Danger,
            url: None,
            id: None,
            sku_id: None,
        })],
        id: None,
    })];

    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some("Wisdom added successfully."))
        .components(Some(&components))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send command response"))?;

    let ctx_clone = Arc::clone(&ctx);
    let token = interaction.token.clone();
    let id = record.phrase;
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(10 * 60)).await;
        let components = [Component::ActionRow(ActionRow {
            components: vec![Component::Button(Button {
                custom_id: Some(format!("delete_wisdom:{}", id)),
                disabled: true,
                emoji: None,
                label: Some("Remove Wisdom".to_string()),
                style: ButtonStyle::Danger,
                url: None,
                id: None,
                sku_id: None,
            })],
            id: None,
        })];
        let _ = ctx_clone
            .http
            .interaction(ctx_clone.application_id)
            .update_response(&token)
            .components(Some(&components))
            .await;
    });

    Ok(())
}

async fn handle_quote(
    ctx: Arc<BotContext>,
    interaction: &Interaction,
    guild_id: Id<GuildMarker>,
    options: &[CommandDataOption],
) -> Result<()> {
    let name = match options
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

    let attachment_id = match options
        .iter()
        .find(|opt| opt.name == "url")
        .and_then(|opt| match opt.value {
            CommandOptionValue::Attachment(id) => Some(id),
            _ => None,
        }) {
        Some(id) => id,
        None => {
            return ctx
                .handle_error(interaction, "Missing required option 'url'")
                .await;
        }
    };

    let data = match &interaction.data {
        Some(InteractionData::ApplicationCommand(data)) => data,
        _ => return Ok(()),
    };

    let attachment = data
        .resolved
        .as_ref()
        .and_then(|r| r.attachments.get(&attachment_id))
        .ok_or_raise(|| {
            AppError::new(ErrorKind::Discord, "Attachment not found in resolved data")
        })?;

    // Sanitize the filename by using the unique attachment ID and the file extension.
    // This prevents path traversal exploits (e.g., ../ or ~) and avoids filename collisions.
    let extension = std::path::Path::new(&attachment.filename)
        .extension()
        .and_then(|ext| ext.to_str())
        .filter(|ext| ext.chars().all(|c| c.is_alphanumeric()))
        .unwrap_or("bin");

    let file_name = format!("{}.{}", attachment.id, extension);

    let response = ctx
        .reqwest
        .get(&attachment.url)
        .send()
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to download attachment"))?;

    let bytes = response
        .bytes()
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to read attachment bytes"))?;

    tokio::fs::create_dir_all("./quotes")
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Failed to create ./quotes directory"))?;

    let path = format!("./quotes/{}", file_name);
    tokio::fs::write(&path, bytes).await.or_raise(|| {
        AppError::new(
            ErrorKind::Internal,
            format!("Failed to write file to {path}"),
        )
    })?;

    let user_id = interaction
        .member
        .as_ref()
        .and_then(|m| m.user.as_ref())
        .or(interaction.user.as_ref())
        .map(|u| u.id)
        .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Could not determine user ID"))?;

    let record = sqlx::query!(
        r#"INSERT INTO "quote" (guild_id, name, url, user_id) VALUES ($1, $2, $3, $4) RETURNING url"#,
        guild_id.get() as i64,
        name,
        file_name,
        user_id.get() as i64
    )
    .fetch_one(&ctx.db)
    .await
    .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while adding quote"))?;

    let components = [Component::ActionRow(ActionRow {
        components: vec![Component::Button(Button {
            custom_id: Some(format!("delete_quote:{}", record.url)),
            disabled: false,
            emoji: None,
            label: Some("Remove Quote".to_string()),
            style: ButtonStyle::Danger,
            url: None,
            id: None,
            sku_id: None,
        })],
        id: None,
    })];

    ctx.http
        .interaction(ctx.application_id)
        .update_response(&interaction.token)
        .content(Some("Quote added successfully."))
        .components(Some(&components))
        .await
        .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send command response"))?;

    let ctx_clone = Arc::clone(&ctx);
    let token = interaction.token.clone();
    let id = record.url;
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(10 * 60)).await;
        let components = [Component::ActionRow(ActionRow {
            components: vec![Component::Button(Button {
                custom_id: Some(format!("delete_quote:{}", id)),
                disabled: true,
                emoji: None,
                label: Some("Remove Quote".to_string()),
                style: ButtonStyle::Danger,
                url: None,
                id: None,
                sku_id: None,
            })],
            id: None,
        })];
        let _ = ctx_clone
            .http
            .interaction(ctx_clone.application_id)
            .update_response(&token)
            .components(Some(&components))
            .await;
    });

    Ok(())
}

/// Handles component interactions for the /add command (e.g., the "Remove" buttons).
pub async fn handle_component(ctx: Arc<BotContext>, interaction: Interaction) -> Result<()> {
    let data = match &interaction.data {
        Some(InteractionData::MessageComponent(data)) => data,
        _ => return Ok(()),
    };

    let custom_id = &data.custom_id;
    if custom_id.starts_with("delete_wisdom:") {
        let phrase = custom_id.trim_start_matches("delete_wisdom:");

        let user_id = interaction
            .member
            .as_ref()
            .and_then(|m| m.user.as_ref())
            .or(interaction.user.as_ref())
            .map(|u| u.id)
            .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Could not determine user ID"))?;

        sqlx::query!(
            r#"DELETE FROM wisdom WHERE phrase = $1 AND user_id = $2"#,
            phrase,
            user_id.get() as i64
        )
        .execute(&ctx.db)
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing wisdom"))?;

        ctx.http
            .interaction(ctx.application_id)
            .create_response(
                interaction.id,
                &interaction.token,
                &InteractionResponse {
                    kind: InteractionResponseType::UpdateMessage,
                    data: Some(InteractionResponseData {
                        content: Some("Wisdom removed successfully.".to_string()),
                        components: Some(vec![]),
                        ..Default::default()
                    }),
                },
            )
            .await
            .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send removal response"))?;
    } else if custom_id.starts_with("delete_quote:") {
        let url = custom_id.trim_start_matches("delete_quote:");

        let user_id = interaction
            .member
            .as_ref()
            .and_then(|m| m.user.as_ref())
            .or(interaction.user.as_ref())
            .map(|u| u.id)
            .ok_or_raise(|| AppError::new(ErrorKind::Discord, "Could not determine user ID"))?;

        let quote = sqlx::query!(
            r#"DELETE FROM "quote" WHERE url = $1 AND user_id = $2 RETURNING url"#,
            url,
            user_id.get() as i64
        )
        .fetch_optional(&ctx.db)
        .await
        .or_raise(|| AppError::new(ErrorKind::Internal, "Database error while removing quote"))?;

        if let Some(q) = quote {
            let path = format!("./quotes/{}", q.url);
            let _ = tokio::fs::remove_file(path).await;
        }

        ctx.http
            .interaction(ctx.application_id)
            .create_response(
                interaction.id,
                &interaction.token,
                &InteractionResponse {
                    kind: InteractionResponseType::UpdateMessage,
                    data: Some(InteractionResponseData {
                        content: Some("Quote removed successfully.".to_string()),
                        components: Some(vec![]),
                        ..Default::default()
                    }),
                },
            )
            .await
            .or_raise(|| AppError::new(ErrorKind::Discord, "Failed to send removal response"))?;
    }

    Ok(())
}
