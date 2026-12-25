<?php

// Reads what the app printed with the platform's own parser (App\Queues\QueueFailedJobs).
// Usage: php parser.php <platform checkout> <output directory> <runtime>

[, $platform, $dir, $runtime] = $argv;
require "{$platform}/vendor/autoload.php";

$answer = new ReflectionMethod(App\Queues\QueueFailedJobs::class, 'answer');
$unknown = (new ReflectionClassConstant(App\Queues\QueueFailedJobs::class, 'UNKNOWN_COMMAND'))->getValue();
$raw = fn (string $name): string => (string) @file_get_contents("{$dir}/{$runtime}-{$name}.txt");
$read = fn (string $name): ?array => $answer->invoke(null, $raw($name));

$list = $read('list');
$show = $read('show');
$row = $list['jobs'][0] ?? [];
$checks = [
    'list' => ($list['type'] ?? null) === 'failed_jobs' && ($list['supported'] ?? null) === true && count($list['jobs']) === 2,
    'a row has what the panel shows' => array_diff(['id', 'connection', 'queue', 'job', 'failed_at', 'exception'], array_keys($row)) === [] && ! str_contains($raw('list'), 'MESSAGE-SENTINEL'),
    'its id is accepted as an argument' => preg_match('/^'.App\Queues\QueueFailedJobs::ID.'$/D', (string) ($row['id'] ?? '')) === 1,
    'show, with the message and no payload' => ($show['type'] ?? null) === 'failed_job' && str_contains((string) ($show['job']['message'] ?? ''), 'MESSAGE-SENTINEL') && ($show['job']['payload'] ?? null) === null,
    'retry' => ($read('retry')['done'] ?? null) === 1,
    'forget' => ($read('forget')['done'] ?? null) === 1,
    'a job that is gone' => ($read('missing')['error'] ?? null) === 'not found',
    'an app without the command' => $read('unknown') === null && preg_match($unknown, $raw('unknown')) === 1,
];
foreach ($checks as $name => $ok) {
    echo ($ok ? 'PASS' : 'FAIL')." parser {$name}\n";
}
if (in_array(false, $checks, true)) {
    foreach (['list', 'show', 'retry', 'forget', 'missing', 'unknown'] as $name) {
        echo "--- {$name}\n".substr($raw($name), 0, 700)."\n";
    }
    exit(1);
}
