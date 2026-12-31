import type {
  IDataObject,
  IExecuteFunctions,
  IHttpRequestMethods,
  ILoadOptionsFunctions,
  INode,
  INodeExecutionData,
  INodePropertyOptions,
  INodeType,
  INodeTypeDescription,
} from 'n8n-workflow';
import { NodeConnectionTypes, NodeOperationError } from 'n8n-workflow';

const JSON_FIELD_NAMES = ['stealth', 'actions', 'variables'];

/**
 * n8n `json`-type collection fields arrive as strings; the Figranium API
 * expects real objects/arrays for stealth, actions, and variables.
 */
function parseJsonFields(node: INode, fields: IDataObject): IDataObject {
  const result: IDataObject = { ...fields };
  for (const key of JSON_FIELD_NAMES) {
    const raw = result[key];
    if (typeof raw === 'string' && raw.trim() !== '') {
      try {
        result[key] = JSON.parse(raw);
      } catch {
        throw new NodeOperationError(node, `Invalid JSON in "${key}" field.`);
      }
    } else if (raw === '' || raw === undefined) {
      delete result[key];
    }
  }
  return result;
}

/**
 * Figranium v0.21 uses cookieStateId instead of statelessExecution.
 * Keep existing n8n workflows working, including PATCH requests where the
 * server no longer translates the legacy field.
 */
function normalizeTaskFields(node: INode, fields: IDataObject): IDataObject {
  const result = parseJsonFields(node, fields);
  if (result.statelessExecution === true && (result.cookieStateId === undefined || result.cookieStateId === '')) {
    result.cookieStateId = null;
  }
  delete result.statelessExecution;
  if (result.cookieStateId === '') {
    delete result.cookieStateId;
  }
  return result;
}

function encodeTaskId(node: INode, value: unknown): string {
  if (typeof value !== 'string' || !value.trim() || value === '.' || value === '..') {
    throw new NodeOperationError(node, 'A valid Task ID is required.');
  }
  return encodeURIComponent(value);
}

export class Figranium implements INodeType {
  methods = {
    loadOptions: {
      async getTasks(this: ILoadOptionsFunctions): Promise<INodePropertyOptions[]> {
        const credentials = await this.getCredentials('figraniumApi');
        const baseUrl = String(credentials.baseUrl || '').replace(/\/+$/, '');

        if (!baseUrl) {
          return [];
        }

        try {
          const response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'GET' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/list`,
              json: true,
              disableFollowRedirect: true,
            },
          );

          const payload = response as IDataObject;
          const tasks = Array.isArray(payload) ? payload : (payload.tasks as IDataObject[] | undefined);
          if (!Array.isArray(tasks)) {
            return [];
          }

          return tasks
            .map((task) => ({
              name: String(task?.name || task?.id || ''),
              value: String(task?.id || ''),
              description: task?.description ? String(task.description) : undefined,
            }))
            .filter((option) => option.value)
            .sort((a, b) => a.name.localeCompare(b.name));
        } catch {
          throw new NodeOperationError(this.getNode(), 'Error fetching tasks from Figranium.', {
            itemIndex: 0,
          });
        }
      },

    },
  };

  description: INodeTypeDescription = {
    displayName: 'Figranium Browsers',
    name: 'figranium',
    icon: { light: 'file:figranium_icon_light.svg', dark: 'file:figranium_icon_dark.svg' },
    group: ['transform'],
    version: 1,
    subtitle: '={{$parameter["operation"] + ": " + $parameter["resource"]}}',
    description: 'Run and manage Figranium tasks and inspect execution results.',
    defaults: {
      name: 'Figranium Browsers',
    },
    inputs: [NodeConnectionTypes.Main],
    outputs: [NodeConnectionTypes.Main],
    usableAsTool: true,
    credentials: [
      {
        name: 'figraniumApi',
        required: true,
      },
    ],
    properties: [
      // ─── Resource selector ───────────────────────────────────────────────
      {
        displayName: 'Resource',
        name: 'resource',
        type: 'options',
        noDataExpression: true,
        options: [
          {
            name: 'Execute',
            value: 'execute',
            description: 'Run a saved task and return its result',
          },
          {
            name: 'Execution',
            value: 'execution',
            description: 'Inspect past execution records',
          },
          {
            name: 'Task Action',
            value: 'task',
            description: 'Manage automation tasks (create, list, update, delete)',
          },
        ],
        default: 'execute',
      },

      // ─── EXECUTE operations ───────────────────────────────────────────────
      {
        displayName: 'Operation',
        name: 'operation',
        type: 'options',
        noDataExpression: true,
        displayOptions: {
          show: {
            resource: ['execute'],
          },
        },
        options: [
          {
            name: 'Execute Task',
            value: 'execute',
            description: 'Run a saved task and return its result',
            action: 'Execute a task',
          },
        ],
        default: 'execute',
      },

      // ─── TASK ACTIONS operations ─────────────────────────────────────────
      {
        displayName: 'Operation',
        name: 'operation',
        type: 'options',
        noDataExpression: true,
        displayOptions: {
          show: {
            resource: ['task'],
          },
        },
        options: [
          {
            name: 'Create',
            value: 'create',
            description: 'Create a new automation task',
            action: 'Create a task',
          },
          {
            name: 'Delete',
            value: 'delete',
            description: 'Permanently delete a task',
            action: 'Delete a task',
          },
          {
            name: 'List',
            value: 'list',
            description: 'Return all task IDs, names, and descriptions',
            action: 'List tasks',
          },
          {
            name: 'Update',
            value: 'update',
            description: 'Update fields on an existing task',
            action: 'Update a task',
          },
        ],
        default: 'list',
      },

      // ─── EXECUTION operations ─────────────────────────────────────────────
      {
        displayName: 'Operation',
        name: 'operation',
        type: 'options',
        noDataExpression: true,
        displayOptions: {
          show: {
            resource: ['execution'],
          },
        },
        options: [
          {
            name: 'List',
            value: 'list',
            description: 'Return a summary of all past executions',
            action: 'List executions',
          },
        ],
        default: 'list',
      },

      // ─── Shared: Task ID (execute / update / delete) ───────────────────────
      {
        displayName: 'Task Name or ID',
        name: 'taskId',
        type: 'options',
        typeOptions: {
          loadOptionsMethod: 'getTasks',
        },
        default: '',
        required: true,
        description:
          'Choose from the list, or specify an ID using an <a href="https://docs.n8n.io/code/expressions/">expression</a>',
        displayOptions: {
          show: {
            resource: ['execute', 'task'],
            operation: ['execute', 'update', 'delete'],
          },
        },
      },

      // ─── Task: Execute — Variables ────────────────────────────────────────
      {
        displayName: 'Variables',
        name: 'variables',
        type: 'fixedCollection',
        default: {},
        description: 'Key-value pairs passed into the task at runtime',
        typeOptions: {
          multipleValues: true,
        },
        displayOptions: {
          show: {
            resource: ['execute', 'task'],
            operation: ['execute'],
          },
        },
        options: [
          {
            name: 'values',
            displayName: 'Variable',
            values: [
              {
                displayName: 'Name',
                name: 'name',
                type: 'string',
                default: '',
                required: true,
              },
              {
                displayName: 'Value',
                name: 'value',
                type: 'string',
                default: '',
              },
            ],
          },
        ],
      },

      // ─── Task: Create — required fields ────────────────────────────────────
      {
        displayName: 'Name',
        name: 'name',
        type: 'string',
        default: '',
        required: true,
        description: 'Descriptive name of the automation task',
        displayOptions: {
          show: {
            resource: ['task'],
            operation: ['create'],
          },
        },
      },
      {
        displayName: 'URL',
        name: 'url',
        type: 'string',
        default: '',
        required: true,
        description: 'Initial URL to navigate to when the task starts',
        displayOptions: {
          show: {
            resource: ['task'],
            operation: ['create'],
          },
        },
      },
      {
        displayName: 'Mode',
        name: 'mode',
        type: 'options',
        options: [
          { name: 'Scrape', value: 'scrape', description: 'Fast, non-interactive, headless' },
          { name: 'Agent', value: 'agent', description: 'Automated browser interaction, multi-step' },
          { name: 'Headful', value: 'headful', description: 'Visible, interactive debug session' },
        ],
        default: 'scrape',
        required: true,
        description: 'Execution mode for the task',
        displayOptions: {
          show: {
            resource: ['task'],
            operation: ['create'],
          },
        },
      },

      // ─── Task: Create / Update — optional fields ───────────────────────────
      {
        displayName: 'Additional Fields',
        name: 'taskAdditionalFields',
        type: 'collection',
        placeholder: 'Add Field',
        default: {},
        displayOptions: {
          show: {
            resource: ['task'],
            operation: ['create'],
          },
        },
        options: [
          { displayName: 'Actions (JSON)', name: 'actions', type: 'json', default: '[]', description: 'Array of sequential action step objects' },
          { displayName: 'Cabinet ID', name: 'cabinetId', type: 'string', default: '', description: 'Cabinet used for intercepted downloads and Upload actions that omit their own Cabinet ID; leave empty to use the default Cabinet' },
          { displayName: 'Cookie State ID', name: 'cookieStateId', type: 'string', default: '', description: 'ID of an existing Cookie State. Leave unset to use the default Cookie State.' },
          { displayName: 'Description', name: 'description', type: 'string', default: '' },
          { displayName: 'Disable Recording', name: 'disableRecording', type: 'boolean', default: false },
          {
            displayName: 'Extraction Format',
            name: 'extractionFormat',
            type: 'options',
            options: [
              { name: 'JSON', value: 'json' },
              { name: 'CSV', value: 'csv' },
            ],
            default: 'json',
          },
          { displayName: 'Extraction Script', name: 'extractionScript', type: 'string', typeOptions: { rows: 3 }, default: '', description: 'Optional post-execution script to extract data' },
          { displayName: 'Human Typing', name: 'humanTyping', type: 'boolean', default: false },
          { displayName: 'Include HTML', name: 'includeHtml', type: 'boolean', default: false },
          { displayName: 'Include Shadow DOM', name: 'includeShadowDom', type: 'boolean', default: true },
          { displayName: 'Rotate Proxies', name: 'rotateProxies', type: 'boolean', default: false },
          { displayName: 'Rotate User Agents', name: 'rotateUserAgents', type: 'boolean', default: false },
          { displayName: 'Rotate Viewport', name: 'rotateViewport', type: 'boolean', default: false },
          { displayName: 'Selector', name: 'selector', type: 'string', default: '', description: 'CSS selector to wait for before starting actions' },
          { displayName: 'Stateless Execution', name: 'statelessExecution', type: 'boolean', default: false },
          { displayName: 'Stealth (JSON)', name: 'stealth', type: 'json', default: '{}', description: 'Stealth/anti-bot config object, e.g. { "allowTypos": true, "cursorGlide": true }' },
          { displayName: 'Variables (JSON)', name: 'variables', type: 'json', default: '{}', description: 'Object of task variable definitions: { name: { type, value } }' },
          { displayName: 'Wait (Seconds)', name: 'wait', type: 'number', default: 3, description: 'Delay after navigation/page loads' },
        ],
      },
      {
        displayName: 'Update Fields',
        name: 'taskUpdateFields',
        type: 'collection',
        placeholder: 'Add Field',
        default: {},
        displayOptions: {
          show: {
            resource: ['task'],
            operation: ['update'],
          },
        },
        options: [
          { displayName: 'Actions (JSON)', name: 'actions', type: 'json', default: '[]' },
          { displayName: 'Cabinet ID', name: 'cabinetId', type: 'string', default: '', description: 'Cabinet used for intercepted downloads and Upload actions that omit their own Cabinet ID; leave empty to use the default Cabinet' },
          { displayName: 'Cookie State ID', name: 'cookieStateId', type: 'string', default: '', description: 'ID of an existing Cookie State. Leave unset to use the default Cookie State.' },
          { displayName: 'Description', name: 'description', type: 'string', default: '' },
          { displayName: 'Disable Recording', name: 'disableRecording', type: 'boolean', default: false },
          {
            displayName: 'Extraction Format',
            name: 'extractionFormat',
            type: 'options',
            options: [
              { name: 'JSON', value: 'json' },
              { name: 'CSV', value: 'csv' },
            ],
            default: 'json',
          },
          { displayName: 'Extraction Script', name: 'extractionScript', type: 'string', typeOptions: { rows: 3 }, default: '' },
          { displayName: 'Human Typing', name: 'humanTyping', type: 'boolean', default: false },
          { displayName: 'Include HTML', name: 'includeHtml', type: 'boolean', default: false },
          { displayName: 'Include Shadow DOM', name: 'includeShadowDom', type: 'boolean', default: true },
          {
            displayName: 'Mode',
            name: 'mode',
            type: 'options',
            options: [
              { name: 'Scrape', value: 'scrape' },
              { name: 'Agent', value: 'agent' },
              { name: 'Headful', value: 'headful' },
            ],
            default: 'scrape',
          },
          { displayName: 'Name', name: 'name', type: 'string', default: '' },
          { displayName: 'Rotate Proxies', name: 'rotateProxies', type: 'boolean', default: false },
          { displayName: 'Rotate User Agents', name: 'rotateUserAgents', type: 'boolean', default: false },
          { displayName: 'Rotate Viewport', name: 'rotateViewport', type: 'boolean', default: false },
          { displayName: 'Selector', name: 'selector', type: 'string', default: '' },
          { displayName: 'Stateless Execution', name: 'statelessExecution', type: 'boolean', default: false },
          { displayName: 'Stealth (JSON)', name: 'stealth', type: 'json', default: '{}' },
          { displayName: 'URL', name: 'url', type: 'string', default: '' },
          { displayName: 'Variables (JSON)', name: 'variables', type: 'json', default: '{}' },
          { displayName: 'Wait (Seconds)', name: 'wait', type: 'number', default: 3 },
        ],
      },

    ],
  };

  async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
    const items = this.getInputData();
    const returnData: INodeExecutionData[] = [];

    const credentials = await this.getCredentials('figraniumApi');
    const baseUrl = String(credentials.baseUrl || '').replace(/\/+$/, '');

    if (!baseUrl) {
      throw new NodeOperationError(this.getNode(), 'Base URL is required in credentials.');
    }

    for (let i = 0; i < items.length; i++) {
      const resource = this.getNodeParameter('resource', i) as string;
      const operation = this.getNodeParameter('operation', i) as string;

      let response: IDataObject | IDataObject[];

      // ── EXECUTE ───────────────────────────────────────────────────────────
      if (resource === 'execute') {
        if (operation === 'execute') {
          const taskId = this.getNodeParameter('taskId', i) as string;
          const variablesRaw = this.getNodeParameter('variables', i) as {
            values?: Array<{ name?: string; value?: string }>;
          };

          const variables: IDataObject = {};
          for (const entry of variablesRaw?.values ?? []) {
            const key = (entry.name || '').trim();
            if (key) variables[key] = entry.value ?? '';
          }

          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'POST' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/${encodeTaskId(this.getNode(), taskId)}/api`,
              body: { variables },
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else {
          throw new NodeOperationError(this.getNode(), `Unsupported execute operation: ${operation}`, { itemIndex: i });
        }

      // ── TASK ──────────────────────────────────────────────────────────────
      } else if (resource === 'task') {
        if (operation === 'execute') {
          const taskId = this.getNodeParameter('taskId', i) as string;
          const variablesRaw = this.getNodeParameter('variables', i) as {
            values?: Array<{ name?: string; value?: string }>;
          };

          const variables: IDataObject = {};
          for (const entry of variablesRaw?.values ?? []) {
            const key = (entry.name || '').trim();
            if (key) variables[key] = entry.value ?? '';
          }

          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'POST' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/${encodeTaskId(this.getNode(), taskId)}/api`,
              body: { variables },
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else if (operation === 'list') {
          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'GET' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/list`,
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else if (operation === 'create') {
          const name = this.getNodeParameter('name', i) as string;
          const url = this.getNodeParameter('url', i) as string;
          const mode = this.getNodeParameter('mode', i) as string;
          const additionalFields = this.getNodeParameter('taskAdditionalFields', i, {}) as IDataObject;

          const body: IDataObject = { name, url, mode, ...normalizeTaskFields(this.getNode(), additionalFields) };

          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'POST' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks`,
              body,
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else if (operation === 'update') {
          const taskId = this.getNodeParameter('taskId', i) as string;
          const updateFields = this.getNodeParameter('taskUpdateFields', i, {}) as IDataObject;

          const body: IDataObject = normalizeTaskFields(this.getNode(), updateFields);

          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'PATCH' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/${encodeTaskId(this.getNode(), taskId)}`,
              body,
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else if (operation === 'delete') {
          const taskId = this.getNodeParameter('taskId', i) as string;

          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'DELETE' as IHttpRequestMethods,
              url: `${baseUrl}/api/tasks/${encodeTaskId(this.getNode(), taskId)}`,
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else {
          throw new NodeOperationError(this.getNode(), `Unsupported task operation: ${operation}`, { itemIndex: i });
        }

      // ── EXECUTION ─────────────────────────────────────────────────────────
      } else if (resource === 'execution') {
        if (operation === 'list') {
          response = await this.helpers.httpRequestWithAuthentication.call(
            this,
            'figraniumApi',
            {
              method: 'GET' as IHttpRequestMethods,
              url: `${baseUrl}/api/executions/list`,
              json: true,
              disableFollowRedirect: true,
            },
          ) as IDataObject;
        } else {
          throw new NodeOperationError(this.getNode(), `Unsupported execution operation: ${operation}`, { itemIndex: i });
        }

      // Existing workflows that saved a removed, session-only operation receive a migration error.
      } else if (resource === 'schedule') {
        throw new NodeOperationError(this.getNode(), 'Schedule administration requires a Figranium workspace session. Use the n8n Schedule Trigger with Execute Task or configure schedules in Figranium.', { itemIndex: i });

      } else {
        throw new NodeOperationError(this.getNode(), `Unsupported resource: ${resource}`, { itemIndex: i });
      }

      // Normalise response: arrays become multiple items, objects become one
      if (Array.isArray(response)) {
        for (const item of response) {
          returnData.push({ json: item as IDataObject, pairedItem: { item: i } });
        }
      } else {
        returnData.push({ json: response as IDataObject, pairedItem: { item: i } });
      }
    }

    return [returnData];
  }
}
