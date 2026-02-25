import { createSlackAdapter } from "@chat-adapter/slack";
import { streamText } from "ai";
import { Chat } from "chat";
import { createWorkersAI } from "workers-ai-provider";
import { createDurableObjectState } from "./state";

export { ChatStateObject } from "./state";

type ConversationMessage = { role: "user" | "assistant"; content: string };

function createBot(env: Env) {
	const slackAdapter = createSlackAdapter({
		botToken: env.SLACK_BOT_TOKEN,
		signingSecret: env.SLACK_SIGNING_SECRET,
	});

	const chat = new Chat({
		userName: "k2wanko-bot",
		adapters: { slack: slackAdapter },
		state: createDurableObjectState(env.CHAT_STATE, "k2wanko-bot"),
	});

	const workersai = createWorkersAI({ binding: env.AI });

	async function buildMessages(
		thread: Parameters<Parameters<typeof chat.onSubscribedMessage>[0]>[0],
		currentMessage: Parameters<
			Parameters<typeof chat.onSubscribedMessage>[0]
		>[1],
	): Promise<ConversationMessage[]> {
		const history: ConversationMessage[] = [];
		let count = 0;
		const limit = 20;

		for await (const msg of thread.messages) {
			if (count >= limit) break;
			if (msg.id === currentMessage.id) {
				count++;
				continue;
			}
			history.push({
				role: msg.author.isMe ? "assistant" : "user",
				content: msg.text,
			});
			count++;
		}

		history.reverse();
		history.push({ role: "user", content: currentMessage.text });
		return history;
	}

	chat.onNewMention(async (thread, message) => {
		await thread.subscribe();

		const messages = await buildMessages(thread, message);
		const result = streamText({
			model: workersai("@cf/meta/llama-3.1-8b-instruct"),
			messages,
		});

		await thread.post(result.textStream);
	});

	chat.onSubscribedMessage(async (thread, message) => {
		if (message.author.isMe) return;

		const messages = await buildMessages(thread, message);
		const result = streamText({
			model: workersai("@cf/meta/llama-3.1-8b-instruct"),
			messages,
		});

		await thread.post(result.textStream);
	});

	return chat;
}

let bot: ReturnType<typeof createBot> | null = null;

export default {
	async fetch(
		request: Request,
		env: Env,
		ctx: ExecutionContext,
	): Promise<Response> {
		if (!bot) bot = createBot(env);

		const url = new URL(request.url);
		if (request.method === "POST" && url.pathname === "/slack/events") {
			return bot.webhooks.slack(request, {
				waitUntil: (task) => ctx.waitUntil(task),
			});
		}

		return new Response("Not Found", { status: 404 });
	},
} satisfies ExportedHandler<Env>;
