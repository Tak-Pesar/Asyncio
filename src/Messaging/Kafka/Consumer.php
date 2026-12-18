<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Messaging\Subscription;

use Tak\Asyncio\Messaging\MessagingError;

use Tak\Asyncio\Errors\ClosedError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

final class Consumer {
	private Subscription $subscription;
	private string $pool;
	private ? Broker $coordinator = null;
	private string $member;
	private int $generation = -1;
	private array $assignment = array();
	private array $positions = array();
	private array $acked = array();
	private array $committed = array();
	private array $watermarks = array();
	private bool $active = true;
	private bool $rejoin = false;
	private int $beating = -1;
	private float $flushed = 0;
	private int $rebalances = 0;

	public function __construct(private Kafka $client,private array $topics,private ? string $group,private string | int $offset,private ? array $partitions,private bool $autoCommit,private float $commitInterval,private float $sessionTimeout,private float $heartbeatInterval,private float $rebalanceTimeout,private int $maxBytes,private float $maxWait,int $capacity,private string $assignor,private array $options){
		if(empty($topics)){
			throw new MessagingError('No topic was given');
		}
		if(in_array($assignor,array('range','roundrobin'),true) === false){
			throw new MessagingError('The assignor must be range or roundrobin');
		}
		$this->member = strval(null);
		$this->pool = 'consumer-'.spl_object_id($this);
		$this->subscription = new Subscription(implode(chr(44),$topics),$capacity,false,function() : void {
			$this->stop();
		},$this->pool);
	}
	public function start() : Subscription {
		async($this->run(...))->ignore();
		return $this->subscription;
	}
	public function getSubscription() : Subscription {
		return $this->subscription;
	}
	public function getAssignment() : array {
		return $this->assignment;
	}
	public function getPositions() : array {
		$positions = array();
		foreach($this->positions as $key => $offset){
			list($topic,$partition) = explode(chr(0),$key);
			$positions[$topic][intval($partition)] = $offset;
		}
		return $positions;
	}
	public function getLag() : array {
		$lag = array();
		foreach($this->positions as $key => $offset){
			list($topic,$partition) = explode(chr(0),$key);
			$lag[$topic][intval($partition)] = max(0,($this->watermarks[$key] ?? $offset) - $offset);
		}
		return $lag;
	}
	public function getStats() : array {
		return array('group'=>$this->group,'member'=>$this->member,'generation'=>$this->generation,'rebalances'=>$this->rebalances,'assignment'=>$this->assignment,'active'=>$this->active);
	}
	public function seek(string $topic,int $partition,int $offset) : void {
		$this->positions[$topic.chr(0).$partition] = $offset;
	}
	public function commit() : void {
		if(is_null($this->group)){
			return;
		}
		$pending = array();
		foreach($this->acked as $key => $offset){
			list($topic,$partition) = explode(chr(0),$key);
			if($offset > ($this->committed[$key] ?? -1) and in_array(intval($partition),$this->assignment[$topic] ?? array(),true)){
				$pending[$topic][intval($partition)] = $offset;
			}
		}
		$this->flushed = microtime(true);
		if(empty($pending) or is_null($this->coordinator)){
			return;
		}
		$body = Buffer::string($this->group).Buffer::int32($this->generation).Buffer::string($this->member).Buffer::int64(-1).Buffer::list($pending,static fn(array $offsets,string $topic) : string => Buffer::string($topic).Buffer::list($offsets,static fn(int $offset,int $partition) : string => Buffer::int32($partition).Buffer::int64($offset).Buffer::string(null)));
		$reply = $this->coordinator->request(Broker::OFFSET_COMMIT,$body);
		foreach($reply->readList(static fn(Buffer $entry) : array => array($entry->readString(),$entry->readList(static fn(Buffer $partition) : array => array($partition->readInt32(),$partition->readInt16())))) as list($topic,$results)){
			foreach($results as list($partition,$code)){
				if($code === 0){
					$this->committed[$topic.chr(0).$partition] = $pending[$topic][$partition];
				} else {
					if(in_array($code,array(22,25,27),true)){
						$this->rejoin = true;
					} else if(in_array($code,array(14,15,16),true)){
						$this->coordinator = null;
						$this->rejoin = true;
					}
					throw Kafka::error($code,'The offsets of the group '.$this->group.' were not committed');
				}
			}
		}
	}
	public function stop() : void {
		if($this->active){
			$this->active = false;
			try {
				if(is_null($this->group) === false and is_null($this->coordinator) === false and $this->generation >= 0){
					try {
						$this->autoCommit and $this->commit();
					} catch(\Throwable){
					}
					$this->coordinator->request(Broker::LEAVE_GROUP,Buffer::string($this->group).Buffer::string($this->member),5);
				}
			} catch(\Throwable){
			} finally {
				$this->subscription->close();
				$this->client->release($this,$this->pool);
				$this->client->release($this,$this->pool.':group');
			}
		}
	}
	private function run() : void {
		$failures = 0;
		try {
			while($this->active){
				try {
					is_null($this->group) ? $this->manual() : $this->join();
					$this->rejoin = false;
					$failures = 0;
					if(is_null($this->group) === false and $this->beating !== $this->generation){
						$this->beating = $this->generation;
						async($this->heartbeat(...),$this->generation)->ignore();
					}
					while($this->active and $this->rejoin === false){
						$this->poll();
						if($this->autoCommit and microtime(true) - $this->flushed >= $this->commitInterval){
							try {
								$this->commit();
							} catch(MessagingError $error){
								$this->client->emit('error',$error);
							}
						}
					}
					if($this->active and $this->autoCommit){
						try {
							$this->commit();
						} catch(\Throwable){
						}
					}
				} catch(MessagingError $error){
					if($this->active === false){
						break;
					}
					$group = in_array($error->getCode(),array(14,15,16,22,25,27),true);
					if(($error->retryable === false and $group === false) or ++$failures > 30){
						throw $error;
					}
					if($error->getCode() === 25){
						$this->member = strval(null);
					}
					if(in_array($error->getCode(),array(13,14,15,16),true)){
						$this->coordinator = null;
					}
					$this->client->emit('error',$error);
					delay(min(2,0.05 * $failures));
				}
			}
		} catch(\Throwable $error){
			if($this->active){
				$this->active = false;
				$this->subscription->close($error instanceof ClosedError ? null : $error);
				$this->client->emit('error',$error);
				try {
					$this->client->release($this,$this->pool);
					$this->client->release($this,$this->pool.':group');
				} catch(\Throwable){
				}
			}
		}
	}
	private function manual() : void {
		if(empty($this->assignment)){
			foreach($this->topics as $topic){
				$this->assignment[$topic] = $this->partitions ?? array_keys($this->client->partitions($topic));
			}
			$this->reset($this->assignment);
		}
	}
	private function join() : void {
		$this->coordinator ??= $this->client->coordinator(strval($this->group),$this->pool.':group');
		$metadata = Buffer::int16(0).Buffer::list($this->topics,Buffer::string(...)).Buffer::bytes(null);
		$protocols = array_unique(array($this->assignor,'range','roundrobin'));
		$body = Buffer::string($this->group).Buffer::int32(intval($this->sessionTimeout * 1000)).Buffer::int32(intval($this->rebalanceTimeout * 1000)).Buffer::string($this->member).Buffer::string('consumer').Buffer::list($protocols,static fn(string $name) : string => Buffer::string($name).Buffer::bytes($metadata));
		$reply = $this->coordinator->request(Broker::JOIN_GROUP,$body,$this->rebalanceTimeout + 10);
		$reply->readInt32();
		$code = $reply->readInt16();
		if($code !== 0){
			throw Kafka::error($code,'The group '.$this->group.' could not be joined');
		}
		$this->generation = $reply->readInt32();
		$protocol = strval($reply->readString());
		$leader = strval($reply->readString());
		$this->member = strval($reply->readString());
		$members = array_column($reply->readList(static fn(Buffer $entry) : array => array(strval($entry->readString()),strval($entry->readBytes()))),1,0);
		$plan = $leader === $this->member ? $this->assign($protocol,$members) : array();
		$body = Buffer::string($this->group).Buffer::int32($this->generation).Buffer::string($this->member).Buffer::list($plan,static fn(array $topics,string $member) : string => Buffer::string($member).Buffer::bytes(Buffer::int16(0).Buffer::list($topics,static fn(array $partitions,string $topic) : string => Buffer::string($topic).Buffer::list($partitions,Buffer::int32(...))).Buffer::bytes(null)));
		$reply = $this->coordinator->request(Broker::SYNC_GROUP,$body,$this->rebalanceTimeout + 10);
		$reply->readInt32();
		$code = $reply->readInt16();
		if($code !== 0){
			throw Kafka::error($code,'The group '.$this->group.' could not be synchronized');
		}
		$assignment = array();
		$data = strval($reply->readBytes());
		if($data !== strval(null)){
			$buffer = new Buffer($data);
			$buffer->readInt16();
			foreach($buffer->readList(static fn(Buffer $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Buffer $partition) : int => $partition->readInt32()))) as list($topic,$partitions)){
				sort($partitions);
				$assignment[$topic] = $partitions;
			}
		}
		$this->assignment = $assignment;
		$this->positions = array();
		$this->rebalances++;
		$this->subscription->clear();
		$body = Buffer::string($this->group).Buffer::list($assignment,static fn(array $partitions,string $topic) : string => Buffer::string($topic).Buffer::list($partitions,Buffer::int32(...)));
		$reply = $this->coordinator->request(Broker::OFFSET_FETCH,$body);
		$missing = array();
		foreach($reply->readList(static fn(Buffer $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Buffer $partition) : array => array($partition->readInt32(),$partition->readInt64(),$partition->readString(),$partition->readInt16())))) as list($topic,$results)){
			foreach($results as list($partition,$offset,$text,$code)){
				if($code !== 0){
					throw Kafka::error($code,'The committed offsets of the group '.$this->group.' could not be read');
				}
				$known = max($offset,$this->acked[$topic.chr(0).$partition] ?? -1);
				if($known < 0){
					$missing[$topic] []= $partition;
				} else {
					$this->positions[$topic.chr(0).$partition] = $known;
					$this->committed[$topic.chr(0).$partition] = $offset;
				}
			}
		}
		$this->reset($missing);
		$this->client->emit('rebalance',$assignment,$this->subscription);
	}
	private function reset(array $partitions,bool $fallback = false) : void {
		foreach($partitions as $topic => $list){
			if(is_int($this->offset) and $this->offset >= 0 and $fallback === false){
				foreach($list as $partition){
					$this->positions[$topic.chr(0).$partition] = $this->offset;
				}
			} else {
				foreach($this->client->offsets($topic,$this->offset === 'earliest' ? 'earliest' : 'latest',$list,$this->pool) as $partition => $offset){
					$this->positions[$topic.chr(0).$partition] = $offset;
				}
			}
		}
	}
	private function assign(string $protocol,array $members) : array {
		$subscriptions = array();
		$plan = array();
		foreach($members as $member => $metadata){
			$buffer = new Buffer($metadata);
			$buffer->readInt16();
			$plan[$member] = array();
			foreach($buffer->readList(static fn(Buffer $entry) : string => strval($entry->readString())) as $topic){
				$subscriptions[$topic] []= $member;
			}
		}
		ksort($subscriptions);
		$turn = 0;
		$everyone = array_keys($members);
		sort($everyone);
		foreach($subscriptions as $topic => $subscribers){
			sort($subscribers);
			$partitions = array_keys($this->client->partitions($topic,true));
			if($protocol === 'roundrobin'){
				foreach($partitions as $partition){
					while(in_array($everyone[$turn % count($everyone)],$subscribers,true) === false){
						$turn++;
					}
					$plan[$everyone[$turn++ % count($everyone)]][$topic] []= $partition;
				}
			} else {
				$share = intdiv(count($partitions),count($subscribers));
				$extra = count($partitions) % count($subscribers);
				$start = 0;
				foreach($subscribers as $index => $member){
					$length = $share + intval($index < $extra);
					if($length > 0){
						$plan[$member][$topic] = array_slice($partitions,$start,$length);
					}
					$start += $length;
				}
			}
		}
		return $plan;
	}
	private function heartbeat(int $generation) : void {
		try {
			while($this->active and $this->rejoin === false and $this->generation === $generation){
				delay($this->heartbeatInterval);
				if($this->active === false or $this->rejoin or $this->generation !== $generation or is_null($this->coordinator)){
					break;
				}
				$reply = $this->coordinator->request(Broker::HEARTBEAT,Buffer::string($this->group).Buffer::int32($this->generation).Buffer::string($this->member),$this->sessionTimeout);
				$reply->readInt32();
				$code = $reply->readInt16();
				if($code !== 0){
					if($code === 25){
						$this->member = strval(null);
					} else if(in_array($code,array(14,15,16),true)){
						$this->coordinator = null;
					}
					$this->rejoin = true;
				}
			}
		} catch(\Throwable){
			if($this->active){
				$this->coordinator = null;
				$this->rejoin = true;
			}
		} finally {
			if($this->beating === $generation){
				$this->beating = -1;
			}
		}
	}
	private function poll() : void {
		$requests = array();
		foreach($this->assignment as $topic => $partitions){
			foreach($partitions as $partition){
				$offset = $this->positions[$topic.chr(0).$partition] ?? null;
				if(is_null($offset) === false){
					$broker = $this->client->leader($topic,$partition,false,$this->pool);
					$requests[$broker->id]['broker'] = $broker;
					$requests[$broker->id]['topics'][$topic][$partition] = $offset;
				}
			}
		}
		if(empty($requests)){
			delay(max(0.05,$this->maxWait));
			return;
		}
		$futures = array();
		foreach($requests as $node => $request){
			$futures[$node] = async(function() use($request) : Buffer {
				$count = array_sum(array_map(count(...),$request['topics']));
				$body = Buffer::int32(-1).Buffer::int32(intval($this->maxWait * 1000)).Buffer::int32(1).Buffer::int32(min(52428800,$this->maxBytes * $count)).Buffer::int8(0).Buffer::list($request['topics'],fn(array $partitions,string $topic) : string => Buffer::string($topic).Buffer::list($partitions,fn(int $offset,int $partition) : string => Buffer::int32($partition).Buffer::int64($offset).Buffer::int32($this->maxBytes)));
				$this->client->count('requests');
				return $request['broker']->request(Broker::FETCH,$body,$this->maxWait + $this->options['timeout']);
			});
		}
		$stale = array();
		$failure = null;
		foreach($futures as $node => $future){
			try {
				$reply = $future->await();
			} catch(MessagingError $error){
				$failure ??= $error;
				foreach(array_keys($requests[$node]['topics']) as $topic){
					$stale[$topic] = true;
				}
				continue;
			}
			$reply->readInt32();
			$topics = $reply->readList(static fn(Buffer $entry) : array => array(strval($entry->readString()),$entry->readList(static function(Buffer $partition) : array {
				$result = array($partition->readInt32(),$partition->readInt16(),$partition->readInt64());
				$partition->readInt64();
				$aborted = $partition->readInt32();
				$aborted > 0 and $partition->take($aborted * 16);
				$result []= strval($partition->readBytes());
				return $result;
			})));
			foreach($topics as list($topic,$partitions)){
				foreach($partitions as list($partition,$code,$watermark,$data)){
					$key = $topic.chr(0).$partition;
					if($code === 1){
						$this->reset(array($topic=>array($partition)),true);
						continue;
					} else if($code !== 0){
						$error = Kafka::error($code,'The partition '.$topic.chr(47).$partition.' could not be read');
						if($error->retryable === false){
							throw $error;
						}
						$stale[$topic] = true;
						continue;
					}
					$this->watermarks[$key] = $watermark;
					if($data === strval(null) or array_key_exists($key,$this->positions) === false){
						continue;
					}
					$records = Records::decode($data,$this->positions[$key],$next);
					if(empty($records) and $next === $this->positions[$key] and strlen($data) >= $this->maxBytes){
						throw new MessagingError('A record batch in '.$topic.chr(47).$partition.' is larger than the fetch size of '.$this->maxBytes.' bytes , raise maxBytes');
					}
					foreach($records as $record){
						$offset = $record['offset'];
						$acker = function(string $action) use($key,$offset) : void {
							if($action === 'ack'){
								$this->acked[$key] = max($this->acked[$key] ?? 0,$offset + 1);
							}
						};
						$this->client->count('received');
						$this->positions[$key] = $offset + 1;
						$this->subscription->push(new Message($topic,strval($record['value']),$record['headers'],null,$record['key'],$offset,false,array('partition'=>$partition,'offset'=>$offset,'timestamp'=>$record['timestamp'],'highWatermark'=>$watermark,'tombstone'=>is_null($record['value'])),$acker));
						if($this->active === false or $this->rejoin){
							return;
						}
					}
					$this->positions[$key] = $next;
				}
			}
		}
		if(empty($stale) === false){
			foreach(array_keys($stale) as $topic){
				try {
					$this->client->partitions($topic,true);
				} catch(MessagingError){
				}
			}
			delay(0.1);
		}
	}
}

?>