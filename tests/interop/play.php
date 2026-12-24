<?php

use Predis\Client;
use Vennacor\Metrics\MetricsException;
use Vennacor\Metrics\Registry;

require '/php-metrics/vendor/autoload.php';

$client = new Client(getenv('REDIS_URL'));
$writers = $settings = $reported = [];
$now = 0;

$connect = function () use ($client, &$settings, &$now, &$reported): Registry {
    return Registry::connect($client, $settings + [
        'clock' => function () use (&$now) {
            return $now;
        },
        'report' => function (Throwable $e) use (&$reported) {
            $reported[] = $e->getMessage();
        },
    ]);
};

$play = function (Registry $writer, array $step) use (&$reported): void {
    $reported = [];

    try {
        match ($step['op']) {
            'counter' => $writer->counter($step['name'], $step['help'], $step['labels']),
            'histogram' => $writer->histogram($step['name'], $step['help'], $step['labels'], $step['buckets']),
            'inc' => $writer->inc($step['name'], $step['labels'], $step['value']),
            'observe' => $writer->observe($step['name'], $step['value'], $step['labels']),
        };
    } catch (MetricsException $e) {
        $reported[] = $e->getMessage();
    }

    if (($reported !== []) !== ($step['refused'] ?? false)) {
        throw new UnexpectedValueException('Wrong outcome for '.json_encode($step).': '.json_encode($reported));
    }
};

while (($line = fgets(STDIN)) !== false) {
    try {
        $request = json_decode($line, true, flags: JSON_THROW_ON_ERROR);

        if (isset($request['step'])) {
            ['settings' => $settings, 'now' => $now, 'writer' => $writer] = $request;
            $play($writers[$writer] ??= $connect(), $request['step']);
            $reply = ['ok' => true];
        } elseif ($request === ['render' => true]) {
            $reply = ['text' => $connect()->render()];
        } elseif ($request === ['reset' => true]) {
            $writers = $settings = [];
            $reply = ['ok' => true];
        } else {
            throw new InvalidArgumentException('Unknown request: '.trim($line));
        }

        $reply = json_encode($reply, JSON_THROW_ON_ERROR);
    } catch (Throwable $e) {
        $reply = json_encode(['error' => $e->getMessage()], JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE);
    }

    echo $reply, "\n";
}
