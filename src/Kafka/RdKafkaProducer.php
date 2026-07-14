<?php

declare(strict_types=1);

namespace SchoolAid\Notifier\Kafka;

use Illuminate\Support\Facades\Log;
use RdKafka\Conf;
use RdKafka\Producer;
use RdKafka\ProducerTopic;
use SchoolAid\Notifier\Contracts\KafkaProducer;
use SchoolAid\Notifier\Exceptions\MissingRdKafkaException;
use Throwable;

final class RdKafkaProducer implements KafkaProducer
{
    private ?Producer $producer = null;

    /** @var array<string, ProducerTopic> */
    private array $topics = [];

    private int $produced = 0;

    private int $failed = 0;

    /** @param array<string, mixed> $config The full config('notifier') array. */
    public function __construct(private readonly array $config) {}

    public function isEnabled(): bool
    {
        return true;
    }

    public function produce(string $topic, string $key, string $json, array $headers): bool
    {
        try {
            $producer = $this->connect();
            $handle = $this->topics[$topic] ??= $producer->newTopic($topic);

            $handle->producev(RD_KAFKA_PARTITION_UA, 0, $json, $key, $headers);
            $producer->poll(0);

            $this->produced++;

            return true;
        } catch (MissingRdKafkaException $e) {
            throw $e;
        } catch (Throwable $e) {
            $this->failed++;
            Log::warning('notifier: kafka produce failed', ['topic' => $topic, 'error' => $e->getMessage()]);

            return false;
        }
    }

    public function flush(int $timeoutMs): int
    {
        if ($this->producer === null) {
            return 0;
        }

        $this->producer->flush($timeoutMs);

        return $this->producer->getOutQLen();
    }

    public function metrics(): array
    {
        return ['produced' => $this->produced, 'failed' => $this->failed];
    }

    private function connect(): Producer
    {
        if ($this->producer !== null) {
            return $this->producer;
        }

        if (! extension_loaded('rdkafka')) {
            throw MissingRdKafkaException::create();
        }

        $conf = new Conf;
        $conf->set('metadata.broker.list', (string) ($this->config['brokers'] ?? 'localhost:9092'));

        foreach (($this->config['producer'] ?? []) as $key => $value) {
            $conf->set($key, is_bool($value) ? ($value ? 'true' : 'false') : (string) $value);
        }

        $conf->setDrMsgCb(function ($kafka, $message): void {
            if ($message->err !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                $this->failed++;
                Log::warning('notifier: kafka delivery failed', [
                    'topic' => $message->topic_name,
                    'error' => rd_kafka_err2str($message->err),
                ]);
            }
        });

        return $this->producer = new Producer($conf);
    }
}
