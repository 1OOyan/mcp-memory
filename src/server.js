import pg from 'pg';
import { pipeline } from '@xenova/transformers';
import { promises as fs } from 'fs';
import fs_sync from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import readline from 'readline';
import dotenv from 'dotenv';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const { Pool } = pg;
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config();

const CONFIG = {
  server: {
    name: process.env.MCP_SERVER_NAME || "memory",
    version: process.env.MCP_SERVER_VERSION || "1.0.0",
    displayName: process.env.MCP_SERVER_DISPLAY_NAME || "Memory Server",
    description: process.env.MCP_SERVER_DESCRIPTION || "A server for storing and retrieving memories with semantic search capabilities",
    publisher: process.env.MCP_SERVER_PUBLISHER || "MCP",
    protocolVersion: process.env.MCP_PROTOCOL_VERSION || "2024-11-05"
  },
  logging: {
    levels: ["error", "warn", "info", "debug"],
    debugFile: process.env.MCP_DEBUG_LOG_PATH || path.join(__dirname, '../memory-debug.log')
  },
  db: {
    connectionString: process.env.DATABASE_URL,
    maxPoolSize: parseInt(process.env.DB_MAX_POOL_SIZE || "20"),
    idleTimeout: parseInt(process.env.DB_IDLE_TIMEOUT || "30000")
  },
  embeddings: {
    model: process.env.EMBEDDINGS_MODEL || "Xenova/all-MiniLM-L6-v2",
    pooling: process.env.EMBEDDINGS_POOLING || "mean",
    normalize: process.env.EMBEDDINGS_NORMALIZE !== "false"
  },
  search: {
    defaultLimit: parseInt(process.env.SEARCH_DEFAULT_LIMIT || "10")
  }
};

const DEBUG_LOG_PATH = CONFIG.logging.debugFile;

function debugLog(message, data = {}) {
  const timestamp = new Date().toISOString();
  const logEntry = `[${timestamp}] ${message} ${JSON.stringify(data, null, 2)}\n`;
  try {
    fs_sync.appendFileSync(DEBUG_LOG_PATH, logEntry);
  } catch (error) {
    console.error(`Failed to write to debug log: ${error.message}`);
  }
}

try {
  fs_sync.writeFileSync(DEBUG_LOG_PATH, `[${new Date().toISOString()}] Memory server starting\n`);
  debugLog('Environment variables:', process.env);
} catch (error) {
  console.error(`Failed to initialize debug log: ${error.message}`);
}

let pool;
try {
  pool = new Pool({
    connectionString: CONFIG.db.connectionString,
    max: CONFIG.db.maxPoolSize,
    idleTimeoutMillis: CONFIG.db.idleTimeout
  });
  console.error("PostgreSQL connection pool initialized");
} catch (error) {
  console.error(`Failed to initialize PostgreSQL connection pool: ${error.message}`);
  process.exit(1);
}

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
  terminal: false
});

let embedder;
let embedderInitializing = false;
let dbInitialized = false;

function sendLogMessage(level, message, context = {}) {
  const logEntry = `[${new Date().toISOString()}] [${level}] ${message} ${JSON.stringify(context)}\n`;
  try {
    process.stderr.write(logEntry);
  } catch (error) {
    console.error(`Error sending log message: ${error.message}`);
  }
}

async function getEmbedder() {
  if (embedder) return embedder;
  if (!embedderInitializing) {
    embedderInitializing = true;
    try {
      sendLogMessage('info', 'Initializing embedder...', { model: CONFIG.embeddings.model });
      embedder = await pipeline('feature-extraction', CONFIG.embeddings.model);
      sendLogMessage('info', 'Embedder initialized successfully');
    } catch (error) {
      sendLogMessage('error', `Error initializing embedder: ${error.message}`, { stack: error.stack });
      embedderInitializing = false;
      throw error;
    }
  } else {
    sendLogMessage('info', 'Waiting for embedder initialization...');
    while (!embedder) {
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
  return embedder;
}

async function initializeDatabase() {
  if (dbInitialized) return;
  try {
    const migrationSQL = await fs.readFile(path.join(__dirname, '../migrations/init.sql'), 'utf8');
    await pool.query(migrationSQL);
    dbInitialized = true;
    sendLogMessage('info', 'Database initialized successfully');
  } catch (error) {
    sendLogMessage('error', `Error initializing database: ${error.message}`, { stack: error.stack });
  }
}

initializeDatabase().catch(err => {
  sendLogMessage('error', `Background database initialization failed: ${err.message}`);
});

function prepareContentForEmbedding(content) {
  if (typeof content === 'string') return content;
  return JSON.stringify(content);
}

async function generateEmbedding(text) {
  try {
    const model = await getEmbedder();
    const output = await model(text, { pooling: 'mean', normalize: true });
    sendLogMessage('debug', 'Generated embedding', { textLength: text.length });
    return Array.from(output.data);
  } catch (error) {
    sendLogMessage('error', 'Failed to generate embedding', { error: error.message });
    throw error;
  }
}

let isInitialized = false;
let hasReceivedInitializedNotification = false;

function initializeServer() {
  try {
    debugLog('initializeServer() called', {
      pid: process.pid,
      nodeVersion: process.version,
      platform: process.platform
    });
    sendLogMessage('info', 'MCP Memory Server starting up', {
      pid: process.pid,
      nodeVersion: process.version,
      platform: process.platform
    });
    process.stdin.setEncoding('utf8');
    process.stdout.setDefaultEncoding('utf8');
    process.stdin.on('end', () => {
      sendLogMessage('info', 'stdin end received, keeping process alive');
    });
    process.stdin.on('error', (error) => {
      sendLogMessage('error', 'stdin error', { error: error.message });
    });
    process.stdout.on('error', (error) => {
      sendLogMessage('error', 'stdout error', { error: error.message });
    });
    setInterval(() => {
      if (!isInitialized) {
        sendLogMessage('debug', 'Waiting for initialization...', { pid: process.pid });
      }
    }, 30000);
    process.stdin.resume();
    sendLogMessage('info', 'Server ready for initialization requests');
    return true;
  } catch (error) {
    sendLogMessage('error', 'Server initialization failed', { error: error.message, stack: error.stack });
    process.exit(1);
  }
}

async function handleListResources() {
  return [
    { name: "memory://types", description: "Lists all available memory types" },
    { name: "memory://tags", description: "Lists all available memory tags" }
  ];
}

async function handleReadResource(resourceName) {
  if (!dbInitialized) await initializeDatabase();
  if (resourceName === "memory://types") {
    const result = await pool.query("SELECT DISTINCT type FROM memories");
    const types = result.rows.map(row => row.type);
    return { content: JSON.stringify(types), mimeType: "application/json" };
  } else if (resourceName === "memory://tags") {
    const result = await pool.query("SELECT DISTINCT unnest(tags) as tag FROM memories");
    const tags = result.rows.map(row => row.tag);
    return { content: JSON.stringify(tags), mimeType: "application/json" };
  } else if (resourceName.startsWith("memory://type/")) {
    const type = resourceName.substring("memory://type/".length);
    const result = await pool.query("SELECT * FROM memories WHERE type = $1", [type]);
    return { content: JSON.stringify(result.rows), mimeType: "application/json" };
  } else {
    throw new Error(`Unknown resource: ${resourceName}`);
  }
}

rl.on('close', () => {
  sendLogMessage('info', 'readline interface closed, keeping process alive');
});

initializeServer();

rl.on('line', async (line) => {
  try {
    sendLogMessage('debug', 'Received message', { length: line.length });
    debugLog('Received raw message', { message: line });

    let message;
    try {
      message = JSON.parse(line);
      debugLog('Parsed message', message);
    } catch (error) {
      sendLogMessage('error', 'Failed to parse JSON', { error: error.message, line });
      return;
    }

    const { jsonrpc, id, method, params = {} } = message;

    if (id === undefined || id === null) {
      if (method === 'initialized' || method === 'notifications/initialized') {
        sendLogMessage('info', 'Received initialized notification');
        hasReceivedInitializedNotification = true;
      }
      return;
    }

    if (jsonrpc !== "2.0") {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0", id, error: { code: -32600, message: "Invalid Request" }
      }) + '\n');
      return;
    }

    if (method === 'initialize') {
      if (isInitialized) {
        process.stdout.write(JSON.stringify({
          jsonrpc: "2.0", id, error: { code: -32002, message: "Server already initialized" }
        }) + '\n');
        return;
      }
      const serverInfo = {
        name: CONFIG.server.name,
        version: CONFIG.server.version,
        displayName: CONFIG.server.displayName,
        description: CONFIG.server.description,
        publisher: CONFIG.server.publisher
      };
      const response = {
        jsonrpc: "2.0",
        id,
        result: {
          serverInfo: serverInfo,
          capabilities: {
            tools: { listChanged: false },
            resources: { listChanged: false, subscribe: false },
            prompts: { listChanged: false },
            logging: { levels: CONFIG.logging.levels }
          },
          protocolVersion: CONFIG.server.protocolVersion
        }
      };
      process.stdout.write(JSON.stringify(response) + '\n');
      isInitialized = true;
      sendLogMessage('info', 'Server initialized successfully');
      return;
    }

    if (!isInitialized) {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0", id, error: { code: -32002, message: "Server not initialized" }
      }) + '\n');
      return;
    }

    switch (method) {
      case 'listTools':
      case 'tools/list':
        const tools = [
          {
            name: "memory.create",
            description: "Create a new memory entry",
            inputSchema: {
              type: "object",
              required: ["type", "content", "source", "confidence"],
              properties: {
                type: { type: "string" },
                content: { type: "object" },
                source: { type: "string" },
                tags: { type: "array", items: { type: "string" } },
                confidence: { type: "number" }
              }
            }
          },
          {
            name: "memory.search",
            description: "Search for memories using semantic similarity",
            inputSchema: {
              type: "object",
              required: ["query"],
              properties: {
                query: { type: "string" },
                type: { type: "string" },
                tags: { type: "array", items: { type: "string" } },
                limit: { type: "number" }
              }
            }
          },
          {
            name: "memory.list",
            description: "List all memories",
            inputSchema: {
              type: "object",
              properties: {
                type: { type: "string" },
                tags: { type: "array", items: { type: "string" } }
              }
            }
          },
          {
            name: "memory.delete",
            description: "Delete a memory entry by ID",
            inputSchema: {
              type: "object",
              required: ["id"],
              properties: {
                id: { type: "string", description: "The UUID of the memory to delete" }
              }
            }
          }
        ];
        process.stdout.write(JSON.stringify({
          jsonrpc: "2.0", id, result: { tools: tools }
        }) + '\n');
        break;

      case 'callTool':
      case 'tools/call':
        const toolName = params.name;
        const toolArgs = params.arguments || params.input || {};

        if (toolName === 'memory.create') {
          try {
            if (!dbInitialized) await initializeDatabase();
            const { type, content, source, tags = [], confidence } = toolArgs;
            const textForEmbedding = prepareContentForEmbedding(content);
            const embedding = await generateEmbedding(textForEmbedding);
            const query = `
              INSERT INTO memories (type, content, source, embedding, tags, confidence)
              VALUES ($1, $2::jsonb, $3, $4::vector, $5, $6)
              RETURNING *
            `;
            const dbResult = await pool.query(query, [
              type, JSON.stringify(content), source, `[${embedding.join(',')}]`, tags, confidence
            ]);
            sendLogMessage('info', 'Memory created successfully', { id: dbResult.rows[0].id });
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: true, memory: dbResult.rows[0] }) }],
                isError: false
              }
            }) + '\n');
          } catch (error) {
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: false, error: error.message }) }],
                isError: true
              }
            }) + '\n');
          }
        } else if (toolName === 'memory.search') {
          try {
            if (!dbInitialized) await initializeDatabase();
            const { query, type, tags, limit = CONFIG.search.defaultLimit } = toolArgs;
            const embedding = await generateEmbedding(query);
            let sqlQuery = `SELECT *, 1 - (embedding <=> $1::vector) as similarity FROM memories WHERE 1=1`;
            const queryParams = [`[${embedding.join(',')}]`];
            let paramCount = 1;
            if (type) { paramCount++; sqlQuery += ` AND type = $${paramCount}`; queryParams.push(type); }
            if (tags && tags.length > 0) { paramCount++; sqlQuery += ` AND tags && $${paramCount}`; queryParams.push(Array.isArray(tags) ? tags : tags.split(',')); }
            sqlQuery += ` ORDER BY similarity DESC LIMIT $${paramCount + 1}`;
            queryParams.push(parseInt(limit));
            const dbResult = await pool.query(sqlQuery, queryParams);
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: true, count: dbResult.rows.length, memories: dbResult.rows }) }],
                isError: false
              }
            }) + '\n');
          } catch (error) {
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: false, error: error.message }) }],
                isError: true
              }
            }) + '\n');
          }
        } else if (toolName === 'memory.list') {
          try {
            if (!dbInitialized) await initializeDatabase();
            const { type, tags } = toolArgs || {};
            let sqlQuery = 'SELECT * FROM memories WHERE 1=1';
            const queryParams = [];
            let paramCount = 0;
            if (type) { paramCount++; sqlQuery += ` AND type = $${paramCount}`; queryParams.push(type); }
            if (tags && tags.length > 0) { paramCount++; sqlQuery += ` AND tags && $${paramCount}`; queryParams.push(Array.isArray(tags) ? tags : tags.split(',')); }
            sqlQuery += ' ORDER BY created_at DESC';
            const dbResult = await pool.query(sqlQuery, queryParams);
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: true, count: dbResult.rows.length, memories: dbResult.rows }) }],
                isError: false
              }
            }) + '\n');
          } catch (error) {
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: false, error: error.message }) }],
                isError: true
              }
            }) + '\n');
          }
        } else if (toolName === 'memory.delete') {
          try {
            if (!dbInitialized) await initializeDatabase();
            const { id: memoryId } = toolArgs;  // FIX: Renamed 'id' to 'memoryId' to avoid shadowing request 'id'
            
            if (!memoryId) {
              process.stdout.write(JSON.stringify({
                jsonrpc: "2.0",
                id,
                result: {
                  content: [{ type: "text", text: JSON.stringify({ success: false, error: "Memory ID is required" }) }],
                  isError: true
                }
              }) + '\n');
              return;
            }
            
            const query = 'DELETE FROM memories WHERE id = $1 RETURNING *';
            const dbResult = await pool.query(query, [memoryId]);
            
            if (dbResult.rows.length === 0) {
              process.stdout.write(JSON.stringify({
                jsonrpc: "2.0",
                id,
                result: {
                  content: [{ type: "text", text: JSON.stringify({ success: false, error: `Memory with ID ${memoryId} not found` }) }],
                  isError: true
                }
              }) + '\n');
            } else {
              sendLogMessage('info', 'Memory deleted successfully', { id: memoryId });
              process.stdout.write(JSON.stringify({
                jsonrpc: "2.0",
                id,
                result: {
                  content: [{ type: "text", text: JSON.stringify({ success: true, deleted: dbResult.rows[0] }) }],
                  isError: false
                }
              }) + '\n');
            }
          } catch (error) {
            process.stdout.write(JSON.stringify({
              jsonrpc: "2.0",
              id,
              result: {
                content: [{ type: "text", text: JSON.stringify({ success: false, error: error.message }) }],
                isError: true
              }
            }) + '\n');
          }
        } else {
          process.stdout.write(JSON.stringify({
            jsonrpc: "2.0", id, error: { code: -32601, message: "Tool not found" }
          }) + '\n');
        }
        break;

      case 'listResources':
      case 'resources/list':
        try {
          const resources = await handleListResources();
          process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result: { resources } }) + '\n');
        } catch (error) {
          process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32000, message: error.message } }) + '\n');
        }
        break;

      case 'readResource':
      case 'resources/read':
        try {
          const { content, mimeType } = await handleReadResource(params.name);
          process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result: { resource: { content, mimeType } } }) + '\n');
        } catch (error) {
          process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32000, message: error.message } }) + '\n');
        }
        break;

      case 'listPrompts':
      case 'prompts/list':
        process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result: { prompts: [] } }) + '\n');
        break;

      default:
        process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32601, message: `Method not found: ${method}` } }) + '\n');
    }
  } catch (error) {
    sendLogMessage('error', 'Failed to process message', { error: error.message, stack: error.stack });
  }
});

process.on('SIGTERM', () => {
  sendLogMessage('info', 'Shutting down...');
  rl.close();
  if (pool) pool.end();
  process.exit(0);
});

process.on('SIGINT', () => {
  sendLogMessage('info', 'Shutting down...');
  rl.close();
  if (pool) pool.end();
  process.exit(0);
});
