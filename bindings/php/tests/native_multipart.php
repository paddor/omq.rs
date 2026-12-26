<?php
// A message arrives whole or not at all, also after a failure in the middle.

declare(strict_types=1);

function same(mixed $expected, mixed $actual, string $what): void
{
    if ($expected === $actual) {
        echo "ok   $what\n";
        return;
    }
    fwrite(STDERR, "FAIL $what: expected " . json_encode($expected) . ', got ' . json_encode($actual) . "\n");
    exit(1);
}

function raised(callable $call): string
{
    try {
        $call();
    } catch (Throwable $e) {
        return get_class($e);
    }
    return 'nothing';
}

function socket(ZMQContext $ctx, int $type): ZMQSocket
{
    $socket = $ctx->getSocket($type);
    $socket->setSockOpt(ZMQ::SOCKOPT_LINGER, 0);
    $socket->setSockOpt(ZMQ::SOCKOPT_RCVTIMEO, 5000);
    $socket->setSockOpt(ZMQ::SOCKOPT_SNDTIMEO, 5000);
    return $socket;
}

/** @return array{ZMQSocket, ZMQSocket} */
function pipe(ZMQContext $ctx, string $name): array
{
    $pull = socket($ctx, ZMQ::SOCKET_PULL);
    $pull->bind("inproc://$name");
    $push = socket($ctx, ZMQ::SOCKET_PUSH);
    $push->connect("inproc://$name");
    return [$push, $pull];
}

$ctx = new ZMQContext(1, false);

[$push, $pull] = pipe($ctx, 'multipart');
same('TypeError', raised(fn() => $push->sendMulti(['one', ['two'], 'three'])), 'a part that is an array is a TypeError');
$push->send('next');
same(['next'], $pull->recvMulti(), 'the parts before it do not join the next message');

$parts = ['a', 'b'];
foreach ($parts as &$part) {
    $part = strtoupper($part);
}
$push->sendMulti($parts);
same(['A', 'B'], $pull->recvMulti(), 'parts can be references');
unset($part);

$push->sendMulti([1, null, 2.5]);
same(['1', '', '2.5'], $pull->recvMulti(), 'parts can be scalars');
$push->sendMulti(['a', 'b'], ZMQ::MODE_SNDMORE);
$push->send('c');
same(['a', 'b', 'c'], $pull->recvMulti(), 'more parts can follow');

// The backend has no peer yet, so the first message cannot go on.
[$push, $frontend] = pipe($ctx, 'device-front');
$backend = socket($ctx, ZMQ::SOCKET_PUSH);
$backend->setSockOpt(ZMQ::SOCKOPT_SNDTIMEO, 0);
$backend->bind('inproc://device-back');
$push->sendMulti(['a', 'b']);
$push->sendMulti(['c', 'd']);
$device = new ZMQDevice($frontend, $backend);
same('ZMQDeviceException', raised(fn() => $device->run()), 'a device reports a message that it cannot send');
$worker = socket($ctx, ZMQ::SOCKET_PULL);
$worker->connect('inproc://device-back');
$device->setIdleCallback(fn() => false, 200);
$device->run();
same(['c', 'd'], $worker->recvMulti(), 'the device goes on with the next whole message');

$capture = socket($ctx, ZMQ::SOCKET_PUSH);
$capture->setSockOpt(ZMQ::SOCKOPT_SNDTIMEO, 0);
$push->sendMulti(['e', 'f']);
$device = new ZMQDevice($frontend, $backend, $capture);
$device->setIdleCallback(fn() => false, 200);
same('ZMQDeviceException', raised(fn() => $device->run()), 'a device reports a message that it cannot capture');

// A signal ends the wait for a peer. PHP calls its handler after run().
$push->sendMulti(['g', 'h']);
$backend = socket($ctx, ZMQ::SOCKET_PUSH);
$backend->bind('inproc://device-signal');
$device = new ZMQDevice($frontend, $backend);
pcntl_signal(SIGALRM, fn() => null);
pcntl_alarm(1);
same('ZMQDeviceException', raised(fn() => $device->run()), 'a signal ends a device that waits');
$worker = socket($ctx, ZMQ::SOCKET_PULL);
$worker->connect('inproc://device-signal');
$device->setIdleCallback(fn() => false, 200);
$device->run();
same(['g', 'h'], $worker->recvMulti(), 'the device goes on with the message it had');
