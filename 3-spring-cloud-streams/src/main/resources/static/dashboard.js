'use strict';

const status = document.querySelector('#status');
const total = document.querySelector('#total');
const pages = document.querySelector('#pages');
const latest = document.querySelector('#latest');
const series = new Map();
const colors = ['#58e3c2', '#91b4ff', '#f6bd78', '#ed9ee3', '#beafef', '#f7998f'];
const clock = new Intl.DateTimeFormat('fr-FR', {timeStyle: 'medium'});

function updateStatus(text, online) {
    const label = status.lastElementChild;
    if (label.textContent !== text) label.textContent = text;
    status.classList.toggle('live', online);
}

if (typeof Chart === 'undefined') {
    updateStatus('Graphique indisponible', false);
} else {
    startDashboard();
}

function startDashboard() {
    const chart = new Chart(document.querySelector('#chart'), {
        type: 'line',
        data: {labels: [], datasets: []},
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            interaction: {mode: 'index', intersect: false},
            plugins: {legend: {display: false}},
            elements: {line: {borderWidth: 2, tension: 0.2}, point: {radius: 2, hoverRadius: 5}},
            scales: {
                x: {ticks: {color: '#acbbcc', maxTicksLimit: 8}, grid: {display: false}},
                y: {beginAtZero: true, suggestedMax: 4, ticks: {color: '#acbbcc', precision: 0},
                    grid: {color: '#29394c'}}
            }
        }
    });

    function addPage(name) {
        const color = colors[series.size % colors.length];
        const item = document.createElement('div');
        item.className = 'page';
        item.style.setProperty('--series-color', color);

        const label = document.createElement('span');
        label.className = 'page-label';
        label.textContent = name;
        const value = document.createElement('strong');
        value.textContent = '—';
        item.append(label, value);
        pages.append(item);

        const dataset = {
            label: name,
            data: Array(chart.data.labels.length).fill(null),
            borderColor: color,
            backgroundColor: color
        };
        series.set(name, {value, dataset});
        chart.data.datasets.push(dataset);
    }

    ['P1', 'P2', 'P3'].forEach(addPage);
    const feed = new EventSource('/analytics');
    feed.addEventListener('analytics', (event) => {
        const {windowEnd, counts} = JSON.parse(event.data);
        const time = new Date(windowEnd);
        const label = clock.format(time);

        Object.keys(counts).forEach((name) => {
            if (!series.has(name)) addPage(name);
        });
        const labels = chart.data.labels;
        labels.push(label);
        if (labels.length > 60) labels.shift();
        for (const [name, {value, dataset}] of series) {
            const count = Object.hasOwn(counts, name) ? counts[name] : 0;
            value.textContent = count;
            dataset.data.push(count);
            if (dataset.data.length > 60) dataset.data.shift();
        }

        total.textContent = Object.values(counts).reduce((sum, count) => sum + count, 0);
        latest.dateTime = time.toISOString();
        latest.textContent = label;
        updateStatus('En direct', true);
        chart.update('none');
    });
    feed.onerror = () => updateStatus('Reconnexion au flux', false);
}
