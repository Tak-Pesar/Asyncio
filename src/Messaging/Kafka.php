<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Messaging\Kafka\Buffer;

use Tak\Asyncio\Messaging\Kafka\Broker;

use Tak\Asyncio\Messaging\Kafka\Records;

use Tak\Asyncio\Messaging\Kafka\Consumer;

use Tak\Asyncio\Errors\ClosedError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

final class Kafka implements Client {
	public const array SCHEMES = array('kafka','tcp','plaintext');
	public const array SECURE = array('kafkas','kafka+ssl','ssl','tls');
	public const int PORT = 9092;

	public const array ERRORS = array(1=>'OFFSET_OUT_OF_RANGE',2=>'CORRUPT_MESSAGE',3=>'UNKNOWN_TOPIC_OR_PARTITION',5=>'LEADER_NOT_AVAILABLE',6=>'NOT_LEADER_OR_FOLLOWER',7=>'REQUEST_TIMED_OUT',8=>'BROKER_NOT_AVAILABLE',9=>'REPLICA_NOT_AVAILABLE',10=>'MESSAGE_TOO_LARGE',13=>'NETWORK_EXCEPTION',14=>'COORDINATOR_LOAD_IN_PROGRESS',15=>'COORDINATOR_NOT_AVAILABLE',16=>'NOT_COORDINATOR',17=>'INVALID_TOPIC_EXCEPTION',18=>'RECORD_LIST_TOO_LARGE',19=>'NOT_ENOUGH_REPLICAS',20=>'NOT_ENOUGH_REPLICAS_AFTER_APPEND',21=>'INVALID_REQUIRED_ACKS',22=>'ILLEGAL_GENERATION',23=>'INCONSISTENT_GROUP_PROTOCOL',24=>'INVALID_GROUP_ID',25=>'UNKNOWN_MEMBER_ID',26=>'INVALID_SESSION_TIMEOUT',27=>'REBALANCE_IN_PROGRESS',28=>'INVALID_COMMIT_OFFSET_SIZE',29=>'TOPIC_AUTHORIZATION_FAILED',30=>'GROUP_AUTHORIZATION_FAILED',31=>'CLUSTER_AUTHORIZATION_FAILED',33=>'UNSUPPORTED_SASL_MECHANISM',34=>'ILLEGAL_SASL_STATE',35=>'UNSUPPORTED_VERSION',36=>'TOPIC_ALREADY_EXISTS',37=>'INVALID_PARTITIONS',38=>'INVALID_REPLICATION_FACTOR',40=>'INVALID_CONFIG',41=>'NOT_CONTROLLER',42=>'INVALID_REQUEST',58=>'SASL_AUTHENTICATION_FAILED',72=>'LISTENER_NOT_FOUND',73=>'TOPIC_DELETION_DISABLED',74=>'FENCED_LEADER_EPOCH',75=>'UNKNOWN_LEADER_EPOCH',79=>'MEMBER_ID_REQUIRED',87=>'INVALID_RECORD',89=>'THROTTLING_QUOTA_EXCEEDED');
	public const array RETRYABLE = array(3,5,6,7,8,9,13,14,15,16,19,20,41,72,74,75,89);

	private array $seeds = array();
	private array $nodes = array();
	private array $topics = array();
	private array $pools = array();
	private array $batches = array();
	private array $sending = array();
	private array $sticky = array();
	private array $consumers = array();
	private array $listeners = array();
	private array $counters = array('published'=>0,'received'=>0,'requests'=>0,'retries'=>0,'errors'=>0,'batches'=>0);
	private ? int $controller = null;
	private float $refreshed = 0;
	private bool $closed = false;
	private bool $connected = false;
	private array $options;
	private Mutex $refreshing;
	private Waiters $idle;

	public function __construct(string | array $servers = 'kafka://127.0.0.1:9092',private string $clientId = 'asyncio',? string $user = null,? string $password = null,string $mechanism = 'PLAIN',private int $acks = -1,private float $requestTimeout = 30,private int $retries = 8,private float $retryDelay = 0.1,private float $linger = 0,private int $batchSize = 1 << 20,private int $maxPending = 100000,private string $compression = 'none',private float $metadataMaxAge = 300,private ? \Closure $partitioner = null,? Connector $connector = null,? TlsContext $tls = null,float $connectTimeout = 10){
		$secure = false;
		foreach((array) $servers as $server){
			list($endpoints) = Session::parse(strval($server),self::PORT,self::SCHEMES,self::SECURE);
			foreach($endpoints as $endpoint){
				$this->seeds []= array($endpoint['host'],$endpoint['port']);
				$secure = ($secure or $endpoint['secure']);
				$user ??= $endpoint['user'];
				$password ??= $endpoint['password'];
			}
		}
		if(in_array($compression,array('none','gzip'),true) === false){
			throw new MessagingError('The compression '.$compression.' is not supported , use none or gzip');
		}
		$this->options = array('clientId'=>$clientId,'timeout'=>$requestTimeout,'connectTimeout'=>$connectTimeout,'connector'=>$connector,'tls'=>$tls,'secure'=>$secure,'user'=>$user,'password'=>$password,'mechanism'=>$mechanism);
		$this->refreshing = new Mutex();
		$this->idle = new Waiters();
	}
	public function connect() : static {
		$this->connected || $this->refresh(array());
		return $this;
	}
	public function on(string $event,\Closure $listener) : static {
		$this->listeners[$event] []= $listener;
		return $this;
	}
	public function publish(string $topic,string | null $body,array $headers = array(),? string $key = null,? int $partition = null,? int $timestamp = null) : mixed {
		if($this->closed){
			throw new ClosedError('The client is closed');
		}
		$count = count($this->partitions($topic));
		if(is_null($partition)){
			if(is_null($this->partitioner) === false){
				$partition = intval(($this->partitioner)($topic,$key,$count,$body));
			} else if(is_null($key) === false){
				$partition = Records::murmur2($key) % $count;
			} else {
				$partition = $this->sticky[$topic] ??= mt_rand(0,$count - 1);
			}
		}
		if($partition < 0 or $partition >= $count){
			throw new MessagingError('The topic '.$topic.' has no partition '.$partition);
		}
		$pending = array_sum(array_map(count(...),$this->batches));
		while($pending >= $this->maxPending){
			$this->idle->wait(-1);
			$pending = array_sum(array_map(count(...),$this->batches));
		}
		$slot = new \stdClass();
		$slot->record = array('key'=>$key,'value'=>$body,'headers'=>$headers,'timestamp'=>$timestamp ?? intval(microtime(true) * 1000));
		$slot->size = strlen(strval($key)) + strlen(strval($body)) + 64;
		$slot->done = false;
		$slot->offset = $slot->error = null;
		$slot->waiter = new Waiters();
		$index = $topic.chr(0).$partition;
		$this->batches[$index] []= $slot;
		if(array_key_exists($index,$this->sending) === false){
			$this->sending[$index] = true;
			async($this->send(...),$topic,$partition)->ignore();
		}
		if($slot->done === false){
			$slot->waiter->wait(-1,null,null,false);
		}
		if(is_null($slot->error) === false){
			throw $slot->error;
		}
		return array('topic'=>$topic,'partition'=>$partition,'offset'=>$slot->offset);
	}
	public function flush(float $timeout = 0) : void {
		while(empty($this->sending) === false){
			$this->idle->wait($timeout > 0 ? $timeout : -1);
		}
	}
	public function subscribe(string | array $topic,? callable $handler = null,? string $group = null,string | int $offset = 'latest',? array $partitions = null,bool $autoCommit = true,float $commitInterval = 5,float $sessionTimeout = 30,float $heartbeatInterval = 3,float $rebalanceTimeout = 60,int $maxBytes = 1 << 20,float $maxWait = 0.5,int $capacity = 1024,string $assignor = 'range') : Subscription {
		if($this->closed){
			throw new ClosedError('The client is closed');
		}
		$consumer = new Consumer($this,(array) $topic,$group,$offset,$partitions,$autoCommit,$commitInterval,$sessionTimeout,$heartbeatInterval,$rebalanceTimeout,$maxBytes,$maxWait,$capacity,$assignor,$this->options);
		$this->consumers[spl_object_id($consumer)] = $consumer;
		$subscription = $consumer->start();
		if(is_null($handler) === false){
			$subscription->consume(static function(Message $message,Subscription $subscription) use($handler) : void {
				$handler($message,$subscription);
				$message->ack();
			},1,fn(\Throwable $error) : null => $this->emit('error',$error));
		}
		return $subscription;
	}
	public function consumer(Subscription $subscription) : ? Consumer {
		foreach($this->consumers as $consumer){
			if($consumer->getSubscription() === $subscription){
				return $consumer;
			}
		}
		return null;
	}
	public function commit(Subscription $subscription) : void {
		$this->consumer($subscription)?->commit();
	}
	public function metadata(? array $topics = null) : array {
		$this->refresh($topics);
		return array('brokers'=>$this->nodes,'controller'=>$this->controller,'topics'=>is_null($topics) ? $this->topics : array_intersect_key($this->topics,array_flip($topics)));
	}
	public function partitions(string $topic,bool $fresh = false) : array {
		for($attempt = 0;;$attempt++){
			if($fresh or array_key_exists($topic,$this->topics) === false or microtime(true) - $this->refreshed > $this->metadataMaxAge){
				$this->refresh(array($topic));
			}
			$partitions = $this->topics[$topic] ?? array('error'=>3,'partitions'=>array());
			if($partitions['error'] === 0 and empty($partitions['partitions']) === false){
				return $partitions['partitions'];
			}
			unset($this->topics[$topic]);
			$error = self::error($partitions['error'] ?: 3,'The topic '.$topic.' is not available');
			if($error->retryable === false or $attempt >= $this->retries){
				throw $error;
			}
			delay(min(2,$this->retryDelay * (2 ** $attempt)));
		}
	}
	public function leader(string $topic,int $partition,bool $fresh = false,string $pool = 'main') : Broker {
		$partitions = $this->partitions($topic,$fresh);
		$leader = $partitions[$partition]['leader'] ?? -1;
		if($leader < 0 or array_key_exists($leader,$this->nodes) === false){
			throw self::error(5,'The partition '.$topic.chr(47).$partition.' has no leader');
		}
		return $this->broker($leader,$pool);
	}
	public function offsets(string $topic,string | int $position = 'latest',? array $partitions = null,string $pool = 'main') : array {
		$timestamp = match($position){ 'latest' => -1 , 'earliest' => -2 , default => intval($position) };
		$offsets = array();
		foreach($partitions ?? array_keys($this->partitions($topic)) as $partition){
			$offsets[$partition] = $this->retry(function(bool $fresh) use($topic,$partition,$timestamp,$pool) : int {
				$reply = $this->leader($topic,$partition,$fresh,$pool)->request(Broker::LIST_OFFSETS,Buffer::int32(-1).Buffer::list(array($topic),static fn(string $name) : string => Buffer::string($name).Buffer::list(array($partition),static fn(int $index) : string => Buffer::int32($index).Buffer::int64($timestamp))));
				$reply->readInt32();
				$reply->readString();
				$reply->readInt32();
				$reply->readInt32();
				$code = $reply->readInt16();
				$reply->readInt64();
				$offset = $reply->readInt64();
				if($code !== 0){
					throw self::error($code,'The offsets of '.$topic.chr(47).$partition.' can not be read');
				}
				return $offset;
			});
		}
		return $offsets;
	}
	public function createTopic(string $name,int $partitions = 1,int $replication = 1,array $configs = array(),float $timeout = 10) : void {
		$this->retry(function() use($name,$partitions,$replication,$configs,$timeout) : void {
			$this->refresh(array());
			$topic = Buffer::string($name).Buffer::int32($partitions).Buffer::int16($replication).Buffer::list(array(),static fn() : string => strval(null)).Buffer::list($configs,static fn(mixed $value,string $key) : string => Buffer::string($key).Buffer::string(is_null($value) ? null : strval($value)));
			$reply = $this->broker($this->controller ?? array_key_first($this->nodes))->request(Broker::CREATE_TOPICS,Buffer::int32(1).$topic.Buffer::int32(intval($timeout * 1000)).Buffer::int8(0),$timeout + 5);
			$reply->readInt32();
			$reply->readInt32();
			$reply->readString();
			$code = $reply->readInt16();
			$message = $reply->readString();
			if($code !== 0){
				throw self::error($code,'The topic '.$name.' could not be created'.(is_null($message) ? strval(null) : ' : '.$message));
			}
		});
		unset($this->topics[$name]);
	}
	public function deleteTopic(string $name,float $timeout = 10) : void {
		$this->retry(function() use($name,$timeout) : void {
			$this->refresh(array());
			$reply = $this->broker($this->controller ?? array_key_first($this->nodes))->request(Broker::DELETE_TOPICS,Buffer::list(array($name),Buffer::string(...)).Buffer::int32(intval($timeout * 1000)),$timeout + 5);
			$reply->readInt32();
			$reply->readInt32();
			$reply->readString();
			$code = $reply->readInt16();
			if($code !== 0){
				throw self::error($code,'The topic '.$name.' could not be deleted');
			}
		});
		unset($this->topics[$name]);
	}
	public function isConnected() : bool {
		return $this->connected and $this->closed === false;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function getStats() : array {
		return $this->counters + array('connected'=>$this->isConnected(),'brokers'=>count($this->nodes),'topics'=>count($this->topics),'pending'=>array_sum(array_map(count(...),$this->batches)),'consumers'=>count($this->consumers));
	}
	public function close() : void {
		if($this->closed === false){
			try {
				$this->flush(5);
			} catch(\Throwable){
			}
			$consumers = $this->consumers;
			$this->consumers = array();
			foreach($consumers as $consumer){
				try {
					$consumer->stop();
				} catch(\Throwable){
				}
			}
			$this->closed = true;
			$this->connected = false;
			$error = new ClosedError('The client was closed');
			foreach($this->batches as $slots){
				foreach($slots as $slot){
					$slot->done = true;
					$slot->error = $error;
					$slot->waiter->wakeAll();
				}
			}
			$this->batches = array();
			foreach($this->pools as $pool){
				foreach($pool as $broker){
					$broker->close();
				}
			}
			$this->pools = array();
			$this->idle->fail($error);
			$this->emit('close');
		}
	}
	public function release(Consumer $consumer,string $pool) : void {
		unset($this->consumers[spl_object_id($consumer)]);
		foreach($this->pools[$pool] ?? array() as $broker){
			$broker->close();
		}
		unset($this->pools[$pool]);
	}
	public function broker(int $node,string $pool = 'main') : Broker {
		if($this->closed){
			throw new ClosedError('The client is closed');
		}
		$broker = $this->pools[$pool][$node] ?? null;
		list($host,$port) = $this->nodes[$node] ?? throw self::error(8,'The broker '.$node.' is not known');
		if(is_null($broker) or $broker->host !== $host or $broker->port !== $port){
			$broker?->close();
			$broker = new Broker($node,$host,$port,$this->options);
			$this->pools[$pool][$node] = $broker;
		}
		return $broker;
	}
	public function coordinator(string $group,string $pool) : Broker {
		return $this->retry(function() use($group,$pool) : Broker {
			$reply = $this->any()->request(Broker::FIND_COORDINATOR,Buffer::string($group).Buffer::int8(0));
			$reply->readInt32();
			$code = $reply->readInt16();
			$message = $reply->readString();
			$node = $reply->readInt32();
			$host = strval($reply->readString());
			$port = $reply->readInt32();
			if($code !== 0){
				throw self::error($code,'The coordinator of the group '.$group.' is not available'.(is_null($message) ? strval(null) : ' : '.$message));
			}
			$this->nodes[$node] ??= array($host,$port);
			return $this->broker($node,$pool);
		});
	}
	public function retry(\Closure $operation) : mixed {
		for($attempt = 0;;$attempt++){
			try {
				return $operation($attempt > 0);
			} catch(MessagingError $error){
				if($error->retryable === false or $attempt >= $this->retries or $this->closed){
					throw $error;
				}
				$this->counters['retries']++;
				delay(min(2,$this->retryDelay * (2 ** $attempt)));
			}
		}
	}
	public function count(string $name,int $amount = 1) : void {
		$this->counters[$name] += $amount;
	}
	public function emit(string $event,mixed ...$arguments) : null {
		foreach($this->listeners[$event] ?? array() as $listener){
			try {
				$listener(...$arguments);
			} catch(\Throwable){
			}
		}
		return null;
	}
	public static function error(int $code,string $context) : MessagingError {
		return new MessagingError($context.' , '.(self::ERRORS[$code] ?? 'the error '.$code),$code,null,in_array($code,self::RETRYABLE,true));
	}
	private function any() : Broker {
		if(empty($this->nodes)){
			$this->refresh(array());
		}
		$connected = array_filter($this->pools['main'] ?? array(),static fn(Broker $broker) : bool => $broker->isConnected() and $broker->id >= 0);
		return empty($connected) ? $this->broker(array_rand($this->nodes)) : $connected[array_rand($connected)];
	}
	private function refresh(? array $topics) : void {
		$asked = microtime(true);
		$permit = $this->refreshing->acquire();
		try {
			if(is_null($topics) === false and $this->refreshed > $asked and empty(array_diff($topics,array_keys($this->topics)))){
				return;
			}
			$candidates = array();
			foreach($this->pools['main'] ?? array() as $broker){
				if($broker->isConnected() and $broker->id >= 0){
					$candidates []= $broker;
				}
			}
			foreach($this->nodes as $node => $address){
				$candidates []= $node;
			}
			foreach($this->seeds as $index => $seed){
				$candidates []= $seed;
			}
			$failure = null;
			foreach($candidates as $candidate){
				$temporary = null;
				try {
					if($candidate instanceof Broker){
						$broker = $candidate;
					} else if(is_int($candidate)){
						$broker = $this->broker($candidate);
					} else {
						$broker = $temporary = new Broker(-1,$candidate[0],$candidate[1],$this->options);
					}
					$reply = $broker->request(Broker::METADATA,Buffer::list($topics,Buffer::string(...)).Buffer::int8(1));
					$this->counters['requests']++;
					$reply->readInt32();
					$nodes = array();
					foreach($reply->readList(static fn(Buffer $entry) : array => array($entry->readInt32(),strval($entry->readString()),$entry->readInt32(),$entry->readString())) as list($node,$host,$port)){
						$nodes[$node] = array($host,$port);
					}
					$reply->readString();
					$this->controller = $reply->readInt32();
					$found = $reply->readList(static fn(Buffer $entry) : array => array('error'=>$entry->readInt16(),'name'=>strval($entry->readString()),'internal'=>$entry->readInt8() !== 0,'partitions'=>$entry->readList(static fn(Buffer $partition) : array => array('error'=>$partition->readInt16(),'id'=>$partition->readInt32(),'leader'=>$partition->readInt32(),'replicas'=>$partition->readList(static fn(Buffer $replica) : int => $replica->readInt32()),'isr'=>$partition->readList(static fn(Buffer $replica) : int => $replica->readInt32())))));
					if(empty($nodes)){
						throw self::error(8,'The cluster reports no brokers');
					}
					$this->nodes = $nodes;
					if(is_null($topics)){
						$this->topics = array();
					}
					foreach($found as $topic){
						$partitions = array_column($topic['partitions'],null,'id');
						ksort($partitions);
						$this->topics[$topic['name']] = array('error'=>$topic['error'],'internal'=>$topic['internal'],'partitions'=>$partitions);
					}
					$this->refreshed = microtime(true);
					$this->connected = true;
					return;
				} catch(\Throwable $error){
					$failure = $error;
					$this->counters['errors']++;
					if($error instanceof MessagingError and $error->retryable === false){
						break;
					}
				} finally {
					$temporary?->close();
				}
			}
			throw $failure instanceof MessagingError ? $failure : new MessagingError('The cluster metadata could not be read : '.strval($failure?->getMessage()),13,$failure,true);
		} finally {
			$permit->release();
		}
	}
	private function send(string $topic,int $partition) : void {
		$index = $topic.chr(0).$partition;
		try {
			$this->linger > 0 and delay($this->linger);
			while(empty($this->batches[$index]) === false and $this->closed === false){
				$slots = array();
				$size = 0;
				while(empty($this->batches[$index]) === false and (empty($slots) or $size + $this->batches[$index][0]->size <= $this->batchSize)){
					$slot = array_shift($this->batches[$index]);
					$size += $slot->size;
					$slots []= $slot;
				}
				$this->idle->wakeAll();
				unset($this->sticky[$topic]);
				try {
					$records = Records::encode(array_map(static fn(\stdClass $slot) : array => $slot->record,$slots),$this->compression);
					$base = $this->retry(function(bool $fresh) use($topic,$partition,$records) : int {
						$body = Buffer::string(null).Buffer::int16($this->acks).Buffer::int32(intval($this->requestTimeout * 1000)).Buffer::list(array($topic),static fn(string $name) : string => Buffer::string($name).Buffer::list(array($partition),static fn(int $id) : string => Buffer::int32($id).Buffer::bytes($records)));
						$broker = $this->leader($topic,$partition,$fresh);
						$this->counters['requests']++;
						if($this->acks === 0){
							async(static fn() : mixed => $broker->request(Broker::PRODUCE,$body,0.001))->ignore();
							return -1;
						}
						$reply = $broker->request(Broker::PRODUCE,$body,$this->requestTimeout + 5);
						$reply->readInt32();
						$reply->readString();
						$reply->readInt32();
						$reply->readInt32();
						$code = $reply->readInt16();
						$offset = $reply->readInt64();
						if($code !== 0){
							throw self::error($code,'The records were not written to '.$topic.chr(47).$partition);
						}
						return $offset;
					});
					$this->counters['batches']++;
					$this->counters['published'] += count($slots);
					foreach($slots as $position => $slot){
						$slot->done = true;
						$slot->offset = $base < 0 ? null : $base + $position;
						$slot->waiter->wakeAll();
					}
				} catch(\Throwable $error){
					$this->counters['errors']++;
					foreach($slots as $slot){
						$slot->done = true;
						$slot->error = $error;
						$slot->waiter->wakeAll();
					}
				}
			}
		} finally {
			unset($this->sending[$index]);
			if(empty($this->batches[$index])){
				unset($this->batches[$index]);
			} else if($this->closed === false){
				$this->sending[$index] = true;
				async($this->send(...),$topic,$partition)->ignore();
			}
			$this->idle->wakeAll();
		}
	}
}

?>