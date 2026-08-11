(() => {
  'use strict';

  const DEPTH_ROWS = 10;
  const TAPE_ROWS = 20;
  const rateSlider = document.querySelector('#rateSlider');
  const rateOutput = document.querySelector('#rateOutput');
  const startButton = document.querySelector('#startSimulation');
  const stopButton = document.querySelector('#stopSimulation');
  const orderForm = document.querySelector('#orderForm');
  const orderStatus = document.querySelector('#orderStatus');
  const askLevels = document.querySelector('#askLevels');
  const bidLevels = document.querySelector('#bidLevels');
  const tradeTape = document.querySelector('#tradeTape');
  const connectionStatus = document.querySelector('#connectionStatus');
  const spreadValue = document.querySelector('#spreadValue');
  const throughputMetric = document.querySelector('#throughputMetric');
  const latencyMetric = document.querySelector('#latencyMetric');
  const ringMetric = document.querySelector('#ringMetric');
  const formatInteger = new Intl.NumberFormat('en-US');
  const formatPrice = new Intl.NumberFormat('en-US', { minimumFractionDigits: 0, maximumFractionDigits: 2 });
  const timeFormatter = new Intl.DateTimeFormat([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  const reusableTimestamp = new Date(0);

  let socket;
  let reconnectTimer = 0;
  let reconnectDelayMs = 500;
  let manuallyClosed = false;
  let stompBuffer = '';
  let pendingSnapshot = null;
  let renderScheduled = false;
  let cachedTimestampMillis = -1;
  let cachedTimestampText = '—';

  const askRows = createBookRows(askLevels);
  const bidRows = createBookRows(bidLevels);
  const tapeRows = createTapeRows(tradeTape);

  function createBookRows(container) {
    const rows = [];
    const fragment = document.createDocumentFragment();
    for (let index = 0; index < DEPTH_ROWS; index += 1) {
      const row = document.createElement('div');
      row.className = 'book-level';
      const price = document.createElement('span');
      const quantity = document.createElement('span');
      const total = document.createElement('span');
      row.append(price, quantity, total);
      rows.push({ row, price, quantity, total });
      fragment.appendChild(row);
    }
    container.appendChild(fragment);
    return rows;
  }

  function createTapeRows(container) {
    const rows = [];
    const fragment = document.createDocumentFragment();
    for (let index = 0; index < TAPE_ROWS; index += 1) {
      const row = document.createElement('li');
      row.className = 'tape-row';
      const time = document.createElement('span');
      time.className = 'tape-time';
      const side = document.createElement('span');
      const price = document.createElement('span');
      const quantity = document.createElement('span');
      row.append(time, side, price, quantity);
      rows.push({ row, time, side, price, quantity });
      fragment.appendChild(row);
    }
    container.appendChild(fragment);
    return rows;
  }

  function setText(element, value) {
    if (element._lastValue !== value) {
      element.textContent = value;
      element._lastValue = value;
    }
  }

  function setDepth(row, percent) {
    const value = `${percent.toFixed(1)}%`;
    if (row._lastDepth !== value) {
      row.style.setProperty('--depth', value);
      row._lastDepth = value;
    }
  }

  function updateRateLabel() {
    rateOutput.value = formatInteger.format(Number(rateSlider.value));
  }

  async function post(url, payload) {
    const options = { method: 'POST', headers: {} };
    if (payload) {
      options.headers['Content-Type'] = 'application/json';
      options.body = JSON.stringify(payload);
    }
    const response = await fetch(url, options);
    if (!response.ok) {
      throw new Error(await response.text() || `Request failed (${response.status})`);
    }
    return response.json();
  }

  function connect() {
    clearTimeout(reconnectTimer);
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    socket = new WebSocket(`${protocol}//${location.host}/ws`);
    connectionStatus.textContent = 'Connecting';

    socket.addEventListener('open', () => {
      reconnectDelayMs = 500;
      sendStomp('CONNECT', { 'accept-version': '1.2', host: location.host });
    });

    socket.addEventListener('message', (event) => consumeStompData(event.data));
    socket.addEventListener('error', () => socket.close());
    socket.addEventListener('close', () => {
      connectionStatus.textContent = manuallyClosed ? 'Disconnected' : 'Reconnecting';
      if (!manuallyClosed) {
        reconnectTimer = window.setTimeout(connect, reconnectDelayMs);
        reconnectDelayMs = Math.min(reconnectDelayMs * 2, 8_000);
      }
    });
  }

  function sendStomp(command, headers) {
    const headerLines = Object.entries(headers).map(([key, value]) => `${key}:${value}`);
    socket.send(`${command}\n${headerLines.join('\n')}\n\n\0`);
  }

  function consumeStompData(data) {
    stompBuffer += data;
    let frameEnd;
    while ((frameEnd = stompBuffer.indexOf('\0')) !== -1) {
      const rawFrame = stompBuffer.slice(0, frameEnd);
      stompBuffer = stompBuffer.slice(frameEnd + 1);
      processStompFrame(rawFrame);
    }
  }

  function processStompFrame(frame) {
    const normalized = frame.replace(/^\n+/, ''); // STOMP heartbeats
    if (!normalized) return;
    const separator = normalized.indexOf('\n\n');
    if (separator === -1) return;
    const command = normalized.slice(0, normalized.indexOf('\n'));
    const body = normalized.slice(separator + 2);

    if (command === 'CONNECTED') {
      connectionStatus.textContent = 'Live feed';
      sendStomp('SUBSCRIBE', { id: 'market-data', destination: '/topic/market-data', ack: 'auto' });
    } else if (command === 'MESSAGE') {
      try {
        pendingSnapshot = JSON.parse(body);
        scheduleRender();
      } catch (error) {
        console.error('Invalid market-data frame', error);
      }
    } else if (command === 'ERROR') {
      console.error('STOMP error', body);
    }
  }

  function scheduleRender() {
    if (!renderScheduled) {
      renderScheduled = true;
      requestAnimationFrame(renderLatestSnapshot);
    }
  }

  function renderLatestSnapshot() {
    renderScheduled = false;
    const snapshot = pendingSnapshot;
    pendingSnapshot = null;
    if (!snapshot) return;

    renderBookSide(askRows, snapshot.asks || [], true);
    renderBookSide(bidRows, snapshot.bids || [], false);
    renderSpread(snapshot.asks || [], snapshot.bids || []);
    renderTape(snapshot.trades || []);
    renderTelemetry(snapshot.telemetry || {});
  }

  function renderBookSide(rows, levels, reverse) {
    let maximum = 1;
    for (let index = 0; index < levels.length; index += 1) {
      maximum = Math.max(maximum, levels[index].quantity);
    }
    let runningQuantity = 0;
    for (let index = 0; index < rows.length; index += 1) {
      const level = reverse ? levels[levels.length - 1 - index] : levels[index];
      const row = rows[index];
      if (!level) {
        setText(row.price, '—'); setText(row.quantity, '—'); setText(row.total, '—'); setDepth(row.row, 0);
        continue;
      }
      runningQuantity += level.quantity;
      setText(row.price, `$${formatPrice.format(level.price)}`);
      setText(row.quantity, formatInteger.format(level.quantity));
      setText(row.total, formatInteger.format(runningQuantity));
      setDepth(row.row, level.quantity * 100 / maximum);
    }
  }

  function renderSpread(asks, bids) {
    if (asks.length && bids.length) {
      setText(spreadValue, `$${formatPrice.format(asks[0].price - bids[0].price)}`);
    } else {
      setText(spreadValue, '—');
    }
  }

  function renderTape(trades) {
    for (let index = 0; index < tapeRows.length; index += 1) {
      const trade = trades[trades.length - 1 - index];
      const row = tapeRows[index];
      if (!trade) {
        setText(row.time, '—'); setText(row.side, '—'); setText(row.price, '—'); setText(row.quantity, '—');
        row.side.className = '';
        continue;
      }
      setText(row.time, formatTradeTime(trade.timestampMillis));
      setText(row.side, trade.side);
      setText(row.price, `$${formatPrice.format(trade.price)}`);
      setText(row.quantity, formatInteger.format(trade.quantity));
      row.side.className = trade.side === 'BUY' ? 'trade-buy' : 'trade-sell';
    }
  }

  function formatTradeTime(timestampMillis) {
    if (timestampMillis !== cachedTimestampMillis) {
      reusableTimestamp.setTime(timestampMillis);
      cachedTimestampText = timeFormatter.format(reusableTimestamp);
      cachedTimestampMillis = timestampMillis;
    }
    return cachedTimestampText;
  }

  function renderTelemetry(telemetry) {
    setText(throughputMetric, `${formatInteger.format(Math.round(telemetry.throughputOrdersPerSecond || 0))} ops/sec`);
    setText(latencyMetric, `${Number(telemetry.averageLatencyMicros || 0).toFixed(2)} µs`);
    setText(ringMetric, `${Number(telemetry.ringBufferUtilizationPercent || 0).toFixed(1)}%`);
  }

  rateSlider.addEventListener('input', updateRateLabel);
  startButton.addEventListener('click', async () => {
    try {
      const status = await post(`/api/simulation/start?ordersPerSecond=${rateSlider.value}`);
      startButton.textContent = status.running ? 'Stress Test Running' : 'Start Stress Test';
    } catch (error) {
      startButton.textContent = 'Start Failed';
      console.error(error);
    }
  });

  stopButton.addEventListener('click', async () => {
    try {
      await post('/api/simulation/stop');
      startButton.textContent = 'Start Stress Test';
    } catch (error) {
      console.error(error);
    }
  });

  orderForm.addEventListener('submit', async (event) => {
    event.preventDefault();
    const payload = {
      symbolId: 1,
      side: new FormData(orderForm).get('side'),
      price: Number(document.querySelector('#priceInput').value),
      quantity: Number(document.querySelector('#quantityInput').value)
    };
    orderStatus.className = 'order-status';
    orderStatus.textContent = 'Submitting order…';
    try {
      const result = await post('/api/orders', payload);
      orderStatus.classList.add('success');
      orderStatus.textContent = `Accepted order #${result.orderId} (sequence ${result.sequence}).`;
    } catch (error) {
      orderStatus.classList.add('error');
      orderStatus.textContent = 'Order rejected. Check the inputs and engine status.';
      console.error(error);
    }
  });

  window.addEventListener('beforeunload', () => {
    manuallyClosed = true;
    clearTimeout(reconnectTimer);
    if (socket) socket.close();
  });

  updateRateLabel();
  connect();
})();
