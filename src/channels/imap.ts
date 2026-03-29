import { ImapFlow } from 'imapflow';

import { readEnvFile } from '../env.js';
import { logger } from '../logger.js';
import { registerChannel, ChannelOpts } from './registry.js';
import { Channel } from '../types.js';

interface ImapConfig {
  host: string;
  port: number;
  tls: boolean;
  user: string;
  password: string;
  pollInterval: number;
  labelAllowlist: string[];
  maxSnippetLength: number;
}

export class ImapChannel implements Channel {
  name = 'imap';

  private client: ImapFlow | null = null;
  private opts: ChannelOpts;
  private config: ImapConfig;
  private pollTimer: ReturnType<typeof setInterval> | null = null;

  constructor(config: ImapConfig, opts: ChannelOpts) {
    this.config = config;
    this.opts = opts;
  }

  async connect(): Promise<void> {
    this.client = new ImapFlow({
      host: this.config.host,
      port: this.config.port,
      secure: this.config.tls,
      auth: {
        user: this.config.user,
        pass: this.config.password,
      },
      logger: false,
    });

    await this.client.connect();
    logger.info(
      { host: this.config.host, user: this.config.user },
      'IMAP connected',
    );
    console.log(
      `\n  IMAP: ${this.config.user} @ ${this.config.host}:${this.config.port}\n`,
    );

    // Emit chat metadata for the inbox
    const jid = `im:${this.config.user}`;
    this.opts.onChatMetadata(
      jid,
      new Date().toISOString(),
      `${this.config.user} INBOX`,
      'imap',
      false,
    );

    // Initial poll + start timer
    await this.poll();
    this.pollTimer = setInterval(() => {
      this.poll().catch((err) => {
        logger.error({ err }, 'IMAP poll error');
      });
    }, this.config.pollInterval);
  }

  private async poll(): Promise<void> {
    if (!this.client) return;

    const jid = `im:${this.config.user}`;
    const group = this.opts.registeredGroups()[jid];
    if (!group) {
      logger.debug({ jid }, 'IMAP group not registered, skipping poll');
      return;
    }

    let lock;
    try {
      lock = await this.client.getMailboxLock('INBOX');
    } catch (err) {
      logger.error({ err }, 'IMAP: failed to lock INBOX');
      return;
    }

    try {
      const result = await this.client.search({ seen: false }, { uid: true });
      if (!result || result.length === 0) return;

      const uids = result as number[];
      logger.info({ count: uids.length }, 'IMAP: found unseen messages');

      for (const uid of uids) {
        try {
          await this.processMessage(uid, jid);
        } catch (err) {
          logger.error({ uid, err }, 'IMAP: failed to process message');
        }
      }
    } finally {
      lock.release();
    }
  }

  private async processMessage(uid: number, jid: string): Promise<void> {
    if (!this.client) return;

    const fetchResult = await this.client.fetchOne(
      String(uid),
      { uid: true, envelope: true },
      { uid: true },
    );
    if (!fetchResult || !fetchResult.envelope) return;
    const msg = fetchResult;

    const envelope = msg.envelope!;
    const from = envelope.from?.[0]?.address || 'unknown';
    const fromName = envelope.from?.[0]?.name || from;
    const subject = envelope.subject || '(no subject)';
    const date = envelope.date?.toISOString() || new Date().toISOString();
    const messageId = `im:${uid}`;

    // Try to download text body, truncate for prompt-injection safety
    let bodyText = '';
    try {
      const { content: stream } = await this.client.download(
        String(uid),
        '1',
        { uid: true },
      );
      const chunks: Buffer[] = [];
      for await (const chunk of stream) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
        if (Buffer.concat(chunks).length > this.config.maxSnippetLength * 2)
          break;
      }
      bodyText = Buffer.concat(chunks)
        .toString('utf-8')
        .slice(0, this.config.maxSnippetLength);
    } catch {
      bodyText = '(could not extract body)';
    }

    // Format message for the agent
    const content = [
      `[UID:${uid}] From: ${fromName} <${from}>`,
      `Subject: ${subject}`,
      `Date: ${date}`,
      '---',
      bodyText,
    ].join('\n');

    // Deliver to NanoClaw
    this.opts.onMessage(jid, {
      id: messageId,
      chat_jid: jid,
      sender: from,
      sender_name: fromName,
      content,
      timestamp: date,
      is_from_me: false,
    });

    // Mark as seen so we don't re-process
    await this.client.messageFlagsAdd(String(uid), ['\\Seen'], { uid: true });

    logger.info({ uid, from, subject }, 'IMAP: delivered email');
  }

  async sendMessage(_jid: string, text: string): Promise<void> {
    if (!this.client) return;

    // Parse label directives from agent response.
    // Format: [LABEL UID:123 Labels/Category]
    const labelPattern = /\[LABEL UID:(\d+)\s+([^\]]+)\]/g;
    let match;

    while ((match = labelPattern.exec(text)) !== null) {
      const uid = parseInt(match[1], 10);
      const label = match[2].trim();

      // Enforce allowlist
      if (!this.config.labelAllowlist.includes(label)) {
        logger.warn({ uid, label }, 'IMAP: label not in allowlist, skipping');
        continue;
      }

      let lock;
      try {
        lock = await this.client.getMailboxLock('INBOX');
      } catch (err) {
        logger.error({ uid, label, err }, 'IMAP: failed to lock INBOX for labeling');
        continue;
      }

      try {
        // IMAP COPY to the label folder (Proton Bridge maps folders to labels)
        await this.client.messageMove(String(uid), label, { uid: true });
        logger.info({ uid, label }, 'IMAP: labeled email');
      } catch (err) {
        logger.error({ uid, label, err }, 'IMAP: failed to label email');
      } finally {
        lock.release();
      }
    }
  }

  isConnected(): boolean {
    return this.client?.usable === true;
  }

  ownsJid(jid: string): boolean {
    return jid.startsWith('im:');
  }

  async disconnect(): Promise<void> {
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.client) {
      await this.client.logout();
      this.client = null;
      logger.info('IMAP disconnected');
    }
  }
}

registerChannel('imap', (opts: ChannelOpts) => {
  const envVars = readEnvFile([
    'IMAP_HOST',
    'IMAP_PORT',
    'IMAP_TLS',
    'IMAP_USER',
    'IMAP_PASSWORD',
    'IMAP_POLL_INTERVAL',
    'LABEL_ALLOWLIST',
  ]);

  const host = process.env.IMAP_HOST || envVars.IMAP_HOST || '';
  const user = process.env.IMAP_USER || envVars.IMAP_USER || '';
  const password = process.env.IMAP_PASSWORD || envVars.IMAP_PASSWORD || '';

  if (!host || !user || !password) {
    logger.warn('IMAP: credentials not set, skipping');
    return null;
  }

  const config: ImapConfig = {
    host,
    port: parseInt(
      process.env.IMAP_PORT || envVars.IMAP_PORT || '993',
      10,
    ),
    tls: (process.env.IMAP_TLS || envVars.IMAP_TLS || 'true') !== 'false',
    user,
    password,
    pollInterval: parseInt(
      process.env.IMAP_POLL_INTERVAL || envVars.IMAP_POLL_INTERVAL || '60000',
      10,
    ),
    labelAllowlist: (
      process.env.LABEL_ALLOWLIST ||
      envVars.LABEL_ALLOWLIST ||
      ''
    )
      .split(',')
      .filter(Boolean),
    maxSnippetLength: 200,
  };

  return new ImapChannel(config, opts);
});
