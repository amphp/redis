<?php declare(strict_types=1);

namespace Amp\Redis;

use Amp\PHPUnit\AsyncTestCase;
use Amp\Pipeline\DisposedException;
use Amp\Pipeline\Queue;
use Revolt\EventLoop;

class RedisSubscriptionTest extends AsyncTestCase
{
    public function testUnsubscribeWhileWaitingForMessage(): void
    {
        $queue = new Queue();
        $subscription = new RedisSubscription($queue->iterate(), $queue->complete(...));

        EventLoop::queue($subscription->unsubscribe(...));

        self::assertSame([], \iterator_to_array($subscription));
    }

    public function testDisposingIteratorWithoutUnsubscribingStillThrows(): void
    {
        $queue = new Queue();
        $iterator = $queue->iterate();
        $subscription = new RedisSubscription($iterator, $queue->complete(...));
        $iterator->dispose();

        $this->expectException(DisposedException::class);
        \iterator_to_array($subscription);
    }
}
