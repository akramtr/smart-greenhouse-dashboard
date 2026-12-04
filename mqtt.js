/**
 * ============================================================
 *  Smart Greenhouse IoT — MQTT Connection Layer
 * ============================================================
 *  هذا الملف مسؤول حصرياً عن الاتصال بخادم MQTT عبر WebSocket
 *  وإرسال الأوامر واستقبال البيانات — معزول تماماً عن الواجهة (DOM).
 *  لتعديل تصميم الواجهة، عدّل ملف dashboard.html فقط دون المساس بهذا الملف.
 * ============================================================
 */

(function (global) {
  'use strict';

  // ── MQTT Broker & Topics Configuration ───────────────────
  const CONFIG = Object.freeze({
    host: 'broker.hivemq.com',
    port: 8884, // WSS port
    path: '/mqtt',
    useSSL: true,
    keepAliveInterval: 30,
    reconnectDelayMs: 3000,
    retryDelayMs: 5000,
    topics: Object.freeze({
      telemetry: 'greenhouse/telemetry',
      command: 'greenhouse/cmd',
      status: 'greenhouse/status',
    }),
  });

  const clientId = 'web_greenhouse_' + Math.random().toString(16).slice(2, 10);

  let client = null;
  let connected = false;
  let reconnectTimer = null;

  // Callbacks provided by the UI layer (dashboard.html)
  let handlers = {
    onStatusChange: null,
    onTelemetry: null,
    onDeviceStatus: null,
    onLog: null,
  };

  function emitLog(message, level = 'info') {
    if (typeof handlers.onLog === 'function') {
      handlers.onLog(message, level);
    }
  }

  function setConnected(state) {
    connected = state;
    if (typeof handlers.onStatusChange === 'function') {
      handlers.onStatusChange(state);
    }
  }

  function scheduleReconnect(delayMs) {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
    }
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, delayMs);
  }

  function createClient() {
    if (typeof Paho === 'undefined' || !Paho.Client) {
      emitLog('Paho MQTT library is not loaded.', 'err');
      return null;
    }

    const pahoClient = new Paho.Client(
      CONFIG.host,
      CONFIG.port,
      CONFIG.path,
      clientId
    );

    pahoClient.onConnectionLost = (resp) => {
      setConnected(false);
      emitLog('Connection lost: ' + (resp.errorMessage || 'unknown'), 'err');
      scheduleReconnect(CONFIG.reconnectDelayMs);
    };

    pahoClient.onMessageArrived = (msg) => {
      const topic = msg.destinationName;
      const payload = msg.payloadString;

      if (topic === CONFIG.topics.telemetry) {
        try {
          const data = JSON.parse(payload);
          if (typeof handlers.onTelemetry === 'function') {
            handlers.onTelemetry(data);
          }
          emitLog('← ' + payload, 'mqtt');
        } catch (err) {
          emitLog('Invalid telemetry JSON: ' + err.message, 'err');
        }
      } else if (topic === CONFIG.topics.status) {
        emitLog('STATUS: ' + payload, 'mqtt');
        if (typeof handlers.onDeviceStatus === 'function') {
          try {
            handlers.onDeviceStatus(JSON.parse(payload));
          } catch (_) {
            handlers.onDeviceStatus({ raw: payload });
          }
        }
      }
    };

    return pahoClient;
  }

  function connect() {
    if (!client) {
      client = createClient();
      if (!client) return;
    }

    if (connected) return;

    emitLog(`Connecting to ${CONFIG.host}:${CONFIG.port}...`, 'info');

    try {
      client.connect({
        useSSL: CONFIG.useSSL,
        keepAliveInterval: CONFIG.keepAliveInterval,
        onSuccess: () => {
          setConnected(true);
          emitLog('Connected ✓', 'mqtt');
          client.subscribe(CONFIG.topics.telemetry);
          client.subscribe(CONFIG.topics.status);
        },
        onFailure: (err) => {
          setConnected(false);
          emitLog(
            'Connection failed: ' + (err && err.errorMessage ? err.errorMessage : 'unknown'),
            'err'
          );
          scheduleReconnect(CONFIG.retryDelayMs);
        },
      });
    } catch (err) {
      setConnected(false);
      emitLog('Connect error: ' + err.message, 'err');
      scheduleReconnect(CONFIG.retryDelayMs);
    }
  }

  function sendCommand(payloadObj) {
    if (!connected || !client) {
      emitLog('⚠ غير متصل بخادم MQTT — تعذر إرسال الأمر', 'err');
      return false;
    }

    try {
      const json = JSON.stringify(payloadObj);
      const msg = new Paho.Message(json);
      msg.destinationName = CONFIG.topics.command;
      client.send(msg);
      emitLog('→ CMD: ' + json, 'mqtt');
      return true;
    } catch (err) {
      emitLog('Publish failed: ' + err.message, 'err');
      return false;
    }
  }

  function init(uiCallbacks = {}) {
    handlers = {
      onStatusChange: uiCallbacks.onStatusChange || null,
      onTelemetry: uiCallbacks.onTelemetry || null,
      onDeviceStatus: uiCallbacks.onDeviceStatus || null,
      onLog: uiCallbacks.onLog || null,
    };
    connect();
  }

  // Public API exposed to the UI layer
  global.GreenhouseMQTT = Object.freeze({
    init,
    connect,
    sendCommand,
    isConnected: () => connected,
    getConfig: () => CONFIG,
  });
})(window);
