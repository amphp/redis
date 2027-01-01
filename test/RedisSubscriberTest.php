<?php declare(strict_types=1);

namespace Amp\Redis;

use Amp\PHPUnit\AsyncTestCase;
use Amp\Redis\Connection\RedisConnectionException;
use Amp\Redis\Connection\RedisConnector;

class RedisSubscriberTest extends AsyncTestCase
{
    public function testConnectionFailureReachesMatchingChannelAndPattern(): void
    {
        $this->setTimeout(1);
        $failure = new RedisConnectionException('Connection failed');
        $connector = $this->createMock(RedisConnector::class);
        $connector->method('connect')->willThrowException($failure);
        $subscriber = new RedisSubscriber($connector);

        $channel = $subscriber->subscribe('foo');
        $pattern = $subscriber->subscribeToPattern('foo');

        foreach ([$pattern, $channel] as $subscription) {
            try {
                \iterator_to_array($subscription);
                self::fail('Expected a connection error');
            } catch (RedisConnectionException $error) {
                self::assertSame($failure, $error->getPrevious());
            }
        }
    }
}
