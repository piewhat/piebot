use std::time::Duration;

use futures::StreamExt;
use serenity::framework::standard::Args;
use serenity::framework::standard::{macros::command, CommandResult};
use serenity::model::prelude::component::ButtonStyle;
use serenity::model::prelude::interaction::InteractionResponseType;
use serenity::model::prelude::*;
use serenity::prelude::*;

#[command]
#[description("Create a queue that a limited number of users can join and then be notified.")]
#[aliases("q")]
#[only_in(guilds)]
async fn queue(ctx: &Context, msg: &Message, mut args: Args) -> CommandResult {
    let amount = args.find::<usize>().unwrap_or(5);
    let name = args.raw().collect::<Vec<&str>>().join(" ");
    let mut members = vec![msg.author.id];

    if amount < 2 {
        msg.reply(&ctx, "amount can't be less than 2.").await?;
        return Ok(());
    }

    let member_list = members
        .iter()
        .map(|m| format!("<@{}> ", m))
        .collect::<String>();

    let m = msg
        .channel_id
        .send_message(&ctx.http, |m| {
            m.embed(|e| {
                e.title(format!("{}'s {} queue.", msg.author.name, name));
                e.description(format!("{} more.", amount - 1));
                e.field("Members", &member_list, false);
                e.color(0xF1C40F)
            });
            m.components(|c| {
                c.create_action_row(|a| {
                    a.create_button(|b| {
                        b.label("Join");
                        b.style(ButtonStyle::Primary);
                        b.custom_id("join")
                    });
                    a.create_button(|b| {
                        b.label("Leave");
                        b.style(ButtonStyle::Secondary);
                        b.custom_id("leave")
                    })
                })
            })
        })
        .await?;

    let mut cib = m
        .await_component_interactions(&ctx)
        .timeout(Duration::from_secs(60 * 120))
        .build();

    while let Some(mci) = cib.next().await {
        let member = mci.member.clone().unwrap().user.id;
        if mci.data.custom_id == "join" {
            if members.contains(&member) {
                mci.defer(&ctx).await?;
                continue;
            }
            members.push(member);
        } else if mci.data.custom_id == "leave" {
            if !members.contains(&member) {
                mci.defer(&ctx).await?;
                continue;
            }
            if let Some(index) = members.iter().position(|x| *x == member) {
                members.remove(index);
            }
        }

        let member_list = if !members.is_empty() {
            members
                .iter()
                .map(|m| format!("<@{}> ", m))
                .collect::<String>()
        } else {
            "None :(".into()
        };

        mci.create_interaction_response(&ctx, |r| {
            r.kind(InteractionResponseType::UpdateMessage)
                .interaction_response_data(|d| {
                    d.embed(|e| {
                        e.title(format!("{}'s {} queue.", msg.author.name, name));
                        e.description(format!("{} more.", amount - members.len()));
                        e.field("Members", &member_list, false);
                        e.color(0xF1C40F)
                    })
                })
        })
        .await?;

        if members.len() == amount {
            break;
        }
    }

    m.delete(&ctx).await?;

    if members.len() == amount {
        /*
        msg.channel_id
            .send_message(&ctx.http, |m| {
                m.embed(|e| {
                    e.title(format!("{}'s {} queue is ready!", msg.author.name, name));
                    e.description(format!(
                        "{}",
                        members
                            .iter()
                            .map(|m| format!("<@{}> ", m))
                            .collect::<String>()
                    ))
                })
            })
            .await?; */
        msg.channel_id
            .say(
                &ctx,
                format!(
                    "{}'s {} is ready! | {}",
                    msg.author.name,
                    name,
                    members
                        .iter()
                        .map(|m| format!("<@{}> ", m))
                        .collect::<String>()
                ),
            )
            .await?;
    } else {
        /*
        msg.channel_id
            .send_message(&ctx.http, |m| {
                m.embed(|e| e.title(format!("{}'s {} queue failed.", msg.author.name, name)))
            })
            .await?; */
        msg.channel_id
            .say(
                &ctx,
                format!("{}'s {} queue failed.", msg.author.name, name),
            )
            .await?;
    }

    Ok(())
}
