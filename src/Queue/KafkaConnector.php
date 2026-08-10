<?php

namespace Aplr\Kafkaesk\Queue;

use Illuminate\Container\Container;
use Illuminate\Support\Arr;
use Illuminate\Queue\Connectors\ConnectorInterface;
use RdKafka\Conf;
use RdKafka\Consumer;
use RdKafka\Producer;
use RdKafka\TopicConf;
use Psr\Log\LoggerInterface;
use Aplr\Kafkaesk\Queue\KafkaQueue;

class KafkaConnector implements ConnectorInterface
{
    /**
     * @var \Psr\Log\LoggerInterface
     */
    private $log;

    /**
     * @var \Illuminate\Container\Container
     */
    private $container;

    /**
     * KafkaConnector constructor.
     *
     * @param \Illuminate\Container\Container  $container
     * @param \Psr\Log\LoggerInterface  $log
     */
    public function __construct(Container $container, LoggerInterface $log)
    {
        $this->container = $container;
        $this->log = $log;
    }

    /**
     * Establish a queue connection.
     *
     * @param array $config
     *
     * @return \Illuminate\Contracts\Queue\Queue
     */
    public function connect(array $config)
    {
        $kafka = $this->container->make('kafka')->connection($config['connection'] ?? 'default');

        return new KafkaQueue(
            $kafka,
            $config,
            $this->log
        );
    }
}
