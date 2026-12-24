<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Messaging\Mqtt\Packet;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

final class Mqtt extends Session {
	public const array SCHEMES = array('mqtt','tcp');
	public const array SECURE = array('mqtts','ssl','tls');
	public const int PORT = 1883;
	public const int FRAME_LIMIT = 268435460;

	private array $subscriptions = array();
	private array $identifiers = array();
	private array $pending = array();
	private array $acks = array();
	private array $incoming = array();
	private array $aliases = array();
	private array $orphans = array();
	private array $server = array();
	private int $packet = 0;
	private int $identifier = 0;
	private bool $present = false;
	private float $sent = 0;
	private float $heard = 0;
	private ? string $pinger = null;
	private Waiters $slots;

	public function __construct(string | array $servers = 'mqtt://127.0.0.1:1883',private int $version = 5,private ? string $clientId = null,private bool $cleanSession = true,private int $keepAlive = 60,private ? string $user = null,private ? string $password = null,private ? array $will = null,private int $sessionExpiry = 0,private int $receiveMaximum = 1024,private ? int $maxInflight = null,private int $maxPacketSize = 0,private float $ackTimeout = 30,private array $properties = array(),private int $maxOrphans = 1024,? Connector $connector = null,? TlsContext $tls = null,float $connectTimeout = 10,bool $reconnect = true,int $maxReconnects = -1,float $reconnectDelay = 0.25,float $maxReconnectDelay = 15){
		parent::__construct($servers,$connector,$tls,$connectTimeout,$reconnect,$maxReconnects,$reconnectDelay,$maxReconnectDelay);
		if(in_array($version,array(4,5),true) === false){
			throw new MessagingError('The protocol version must be 4 for MQTT 3.1.1 or 5 for MQTT 5.0');
		}
		if(is_null($clientId) and $cleanSession === false){
			throw new MessagingError('A persistent session needs a client identifier');
		}
		$this->clientId ??= 'asyncio-'.bin2hex(random_bytes(8));
		$this->maxInflight ??= $version === 5 ? 1024 : 20;
		$this->slots = new Waiters();
		$this->counters += array('acknowledged'=>0,'retransmitted'=>0);
	}
	public function publish(string $topic,string $body,array $headers = array(),int $qos = 0,bool $retain = false,array $properties = array(),float $timeout = 0) : mixed {
		Packet::topic($topic);
		if($qos < 0 or $qos > 2){
			throw new MessagingError('The quality of service must be 0 , 1 or 2');
		}
		$connection = $this->connection();
		if($qos > intval($this->server['maximumQos'] ?? 2)){
			throw new MessagingError('The server only supports the quality of service '.$this->server['maximumQos']);
		}
		if($retain and intval($this->server['retainAvailable'] ?? 1) === 0){
			throw new MessagingError('The server does not support retained messages');
		}
		$extra = strval(null);
		if($this->version === 5){
			$extra = Packet::properties($properties + (empty($headers) ? array() : array('userProperties'=>$headers)));
		} else if(empty($headers) === false or empty($properties) === false){
			throw new MessagingError('Message properties need MQTT 5.0');
		}
		$limit = intval($this->server['maximumPacketSize'] ?? 0);
		if($limit > 0 and strlen($topic) + strlen($extra) + strlen($body) + 9 > $limit){
			throw new MessagingError('The message is larger than the maximum packet size of '.$limit.' bytes');
		}
		if($qos === 0){
			$connection->write(Packet::build(Packet::PUBLISH,intval($retain),Packet::string($topic).$extra.$body));
			$this->sent = microtime(true);
			$this->counters['published']++;
			return null;
		}
		while(count($this->pending) >= max(1,min($this->maxInflight,intval($this->server['receiveMaximum'] ?? 65535)))){
			$this->slots->wait($timeout > 0 ? $timeout : -1);
		}
		$entry = new \stdClass();
		$entry->id = $this->identifier();
		$entry->qos = $qos;
		$entry->state = 'publish';
		$entry->flags = $qos << 1 | intval($retain);
		$entry->body = Packet::string($topic).pack('n',$entry->id).$extra.$body;
		$entry->waiter = new Waiters();
		$entry->done = false;
		$entry->error = null;
		$this->pending[$entry->id] = $entry;
		try {
			try {
				$this->connection()->write(Packet::build(Packet::PUBLISH,$entry->flags,$entry->body));
				$this->sent = microtime(true);
			} catch(ClosedError $error){
				if($this->closed){
					throw $error;
				}
			}
			if($entry->done === false){
				$entry->waiter->wait($timeout > 0 ? $timeout : $this->ackTimeout);
			}
		} catch(TimeoutError $error){
			throw new TimeoutError('The server did not acknowledge the message within '.($timeout > 0 ? $timeout : $this->ackTimeout).' seconds',0,$error);
		} finally {
			if($entry->done === false){
				unset($this->pending[$entry->id]);
				$this->slots->wake();
			}
		}
		if(is_null($entry->error) === false){
			throw $entry->error;
		}
		$this->counters['published']++;
		return null;
	}
	public function subscribe(string $topic,? callable $handler = null,int $qos = 0,int $capacity = 1024,bool $drop = false,bool $noLocal = false,bool $retainAsPublished = false,int $retainHandling = 0,bool $manualAck = false) : Subscription {
		Packet::filter($topic);
		if(array_key_exists($topic,$this->subscriptions)){
			throw new MessagingError('The topic filter '.$topic.' is already subscribed');
		}
		$this->connection();
		$options = $this->version === 5 ? ($qos | intval($noLocal) << 2 | intval($retainAsPublished) << 3 | $retainHandling << 4) : $qos;
		$identifier = ($this->version === 5 and intval($this->server['subscriptionIdentifierAvailable'] ?? 1) === 1) ? ++$this->identifier : null;
		$subscription = new Subscription($topic,$capacity,$drop,function(Subscription $subscription) : void {
			unset($this->subscriptions[$subscription->topic],$this->identifiers[intval($subscription->id)]);
			if($this->isConnected()){
				try {
					$this->exchange(Packet::UNSUBSCRIBE,($this->version === 5 ? Packet::properties(array()) : strval(null)).Packet::string($subscription->topic));
				} catch(\Throwable){
				}
			}
		},$identifier,array('qos'=>$qos,'options'=>$options,'manual'=>$manualAck));
		$this->subscriptions[$topic] = $subscription;
		is_null($identifier) || $this->identifiers[$identifier] = $topic;
		foreach($this->orphans as $index => $message){
			if(Packet::matches($topic,$message->topic)){
				unset($this->orphans[$index]);
				$subscription->push($message);
			}
		}
		try {
			$ack = $this->exchange(Packet::SUBSCRIBE,$this->filter($subscription));
			$code = $ack->remaining() > 0 ? $ack->byte() : 0x80;
			if($code >= 0x80){
				throw new MessagingError('The server refused the subscription to '.$topic.($this->version === 5 ? ' : '.Packet::reason($code) : strval(null)),$code);
			}
			$subscription->state['qos'] = $code;
		} catch(\Throwable $error){
			unset($this->subscriptions[$topic],$this->identifiers[intval($identifier)]);
			$subscription->close();
			throw $error;
		}
		is_null($handler) || $subscription->consume($handler,1,fn(\Throwable $error) : null => $this->emit('error',$error));
		return $subscription;
	}
	public function getClientId() : string {
		return strval($this->clientId);
	}
	public function getServerProperties() : array {
		return $this->server;
	}
	public function hasSession() : bool {
		return $this->present;
	}
	public function getStats() : array {
		return $this->counters + array('connected'=>$this->isConnected(),'subscriptions'=>count($this->subscriptions),'inflight'=>count($this->pending),'orphans'=>count($this->orphans),'version'=>$this->version === 5 ? '5.0' : '3.1.1');
	}
	protected function handshake(Connection $connection,array $server) : void {
		$user = $this->user ?? $server['user'];
		$password = $this->password ?? $server['password'];
		$flags = intval($this->cleanSession) << 1 | intval(is_null($user) === false) << 7 | intval(is_null($password) === false) << 6;
		$payload = Packet::string(strval($this->clientId));
		if(is_null($this->will) === false){
			$flags |= 0x04 | intval($this->will['qos'] ?? 0) << 3 | intval($this->will['retain'] ?? false) << 5;
			$payload .= ($this->version === 5 ? Packet::properties($this->will['properties'] ?? array()) : strval(null)).Packet::string(Packet::topic(strval($this->will['topic']))).Packet::string(strval($this->will['body'] ?? null));
		}
		$payload .= (is_null($user) ? strval(null) : Packet::string($user)).(is_null($password) ? strval(null) : Packet::string($password));
		$head = Packet::string('MQTT').chr($this->version).chr($flags).pack('n',$this->keepAlive);
		if($this->version === 5){
			$head .= Packet::properties(array_filter(array('sessionExpiry'=>$this->sessionExpiry ?: null,'receiveMaximum'=>$this->receiveMaximum,'maximumPacketSize'=>$this->maxPacketSize ?: null),static fn(? int $value) : bool => is_null($value) === false) + $this->properties);
		}
		$connection->write(Packet::build(Packet::CONNECT,0,$head.$payload),$this->connectTimeout);
		$packet = self::read($connection,$this->connectTimeout);
		if(is_null($packet) or $packet->type !== Packet::CONNACK){
			throw new MessagingError('The server did not acknowledge the connection',0,null,true);
		}
		$present = boolval($packet->byte() & 1);
		$code = $packet->byte();
		$properties = ($this->version === 5 and $packet->remaining() > 0) ? $packet->props() : array();
		if($code !== 0){
			$reason = $this->version === 5 ? Packet::reason($code) : (Packet::REFUSALS[$code] ?? 'Return code '.$code);
			throw new MessagingError('The server refused the connection : '.$reason.(isset($properties['reasonString']) ? ' , '.$properties['reasonString'] : strval(null)),$code,null,in_array($code,array(3,0x88,0x89,0x8b,0x9f),true));
		}
		$this->server = $properties;
		$this->present = $present;
		$this->clientId = $properties['assignedClientId'] ?? $this->clientId;
		$this->keepAlive = intval($properties['serverKeepAlive'] ?? $this->keepAlive);
		$this->aliases = array();
		$this->sent = $this->heard = microtime(true);
	}
	protected function restore() : void {
		$connection = $this->connection;
		if($this->present === false){
			$this->incoming = array();
			foreach($this->subscriptions as $subscription){
				$connection->write(Packet::build(Packet::SUBSCRIBE,2,pack('n',$this->identifier()).$this->filter($subscription)));
			}
		}
		foreach($this->pending as $entry){
			$this->counters['retransmitted']++;
			if($entry->state === 'publish'){
				$connection->write(Packet::build(Packet::PUBLISH,$entry->flags | 0x08,$entry->body));
			} else {
				$connection->write(Packet::build(Packet::PUBREL,2,pack('n',$entry->id)));
			}
		}
	}
	protected function goodbye(Connection $connection) : void {
		$connection->write(Packet::build(Packet::DISCONNECT,0,strval(null)),1);
	}
	protected function lost(\Throwable $error,bool $final) : void {
		foreach($this->acks as $waiter){
			$waiter->fail($error);
		}
		if($final){
			if(is_null($this->pinger) === false){
				Loop::cancel($this->pinger);
				$this->pinger = null;
			}
			$pending = $this->pending;
			$this->pending = array();
			foreach($pending as $entry){
				$entry->done = true;
				$entry->error = $error;
				$entry->waiter->wakeAll();
			}
			$this->slots->fail($error);
			$subscriptions = $this->subscriptions;
			$this->subscriptions = $this->identifiers = array();
			foreach($subscriptions as $subscription){
				$subscription->close($error instanceof ClosedError ? null : $error);
			}
		}
	}
	protected function loop(Connection $connection) : void {
		if(is_null($this->pinger) and $this->keepAlive > 0){
			$reference = \WeakReference::create($this);
			$this->pinger = Loop::unreference(Loop::repeat(max(0.05,$this->keepAlive / 4),static function() use($reference) : void {
				$reference->get()?->alive();
			}));
		}
		while(is_null($packet = self::read($connection)) === false){
			$this->heard = microtime(true);
			switch($packet->type){
				case Packet::PUBLISH:
					$this->incoming($connection,$packet);
					break;
				case Packet::PUBACK:
				case Packet::PUBCOMP:
					$id = $packet->short();
					$code = ($this->version === 5 and $packet->type === Packet::PUBACK and $packet->remaining() > 0) ? $packet->byte() : 0;
					$this->complete($id,$code >= 0x80 ? new MessagingError('The server refused the message : '.Packet::reason($code),$code) : null);
					break;
				case Packet::PUBREC:
					$id = $packet->short();
					$code = ($this->version === 5 and $packet->remaining() > 0) ? $packet->byte() : 0;
					if($code >= 0x80){
						$this->complete($id,new MessagingError('The server refused the message : '.Packet::reason($code),$code));
					} else {
						if(array_key_exists($id,$this->pending)){
							$this->pending[$id]->state = 'release';
						}
						$connection->write(Packet::build(Packet::PUBREL,2,pack('n',$id)));
					}
					break;
				case Packet::PUBREL:
					$id = $packet->short();
					unset($this->incoming[$id]);
					$connection->write(Packet::build(Packet::PUBCOMP,0,pack('n',$id)));
					break;
				case Packet::SUBACK:
				case Packet::UNSUBACK:
					$id = $packet->short();
					if($this->version === 5 and $packet->remaining() > 0){
						$packet->props();
					}
					if(array_key_exists($id,$this->acks)){
						$this->acks[$id]->wakeAll($packet);
					}
					break;
				case Packet::PINGRESP:
					break;
				case Packet::DISCONNECT:
					$code = $packet->remaining() > 0 ? $packet->byte() : 0;
					$properties = $packet->remaining() > 0 ? $packet->props() : array();
					throw new MessagingError('The server closed the connection : '.Packet::reason($code).(isset($properties['reasonString']) ? ' , '.$properties['reasonString'] : strval(null)),in_array($code,array(0x87,0x8e,0x98),true) ? -$code : $code,null,in_array($code,array(0x87,0x8e,0x98),true) === false);
				default:
					throw new MessagingError('The server sent a packet of the type '.$packet->type.' that is not expected',0,null,true);
			}
		}
	}
	private function incoming(Connection $connection,Packet $packet) : void {
		$qos = $packet->flags >> 1 & 3;
		$topic = $packet->text();
		$id = $qos > 0 ? $packet->short() : null;
		$properties = $this->version === 5 ? $packet->props() : array();
		$body = $packet->rest();
		if(isset($properties['topicAlias'])){
			if($topic === strval(null)){
				$topic = $this->aliases[$properties['topicAlias']] ?? throw new MessagingError('The server used a topic alias that is not known',0,null,true);
			} else {
				$this->aliases[$properties['topicAlias']] = $topic;
			}
		}
		$this->counters['received']++;
		$duplicate = ($qos === 2 and array_key_exists(intval($id),$this->incoming));
		$targets = array();
		if(empty($properties['subscriptionIdentifier']) === false){
			foreach($properties['subscriptionIdentifier'] as $identifier){
				$filter = $this->identifiers[$identifier] ?? null;
				is_null($filter) || $targets[$filter] = $this->subscriptions[$filter];
			}
		}
		if(empty($targets)){
			foreach($this->subscriptions as $filter => $subscription){
				if(Packet::matches($filter,$topic)){
					$targets[$filter] = $subscription;
				}
			}
		}
		$manual = ($qos > 0 and empty(array_filter($targets,static fn(Subscription $subscription) : bool => $subscription->state['manual'])) === false);
		$confirm = function() use($qos,$id) : void {
			try {
				$this->connection?->write(Packet::build($qos === 1 ? Packet::PUBACK : Packet::PUBREC,0,pack('n',$id)));
				$this->counters['acknowledged']++;
			} catch(\Throwable){
			}
		};
		if($duplicate === false){
			if($qos === 2){
				$this->incoming[$id] = true;
			}
			$attributes = array('qos'=>$qos,'retained'=>boolval($packet->flags & 1),'properties'=>$properties);
			$acker = $manual ? static function(string $action) use($confirm) : void {
				$action === 'progress' || $confirm();
			} : null;
			$message = new Message($topic,$body,$properties['userProperties'] ?? array(),$properties['responseTopic'] ?? null,null,$id,boolval($packet->flags & 8),$attributes,$acker);
			foreach($targets as $subscription){
				$subscription->push($message);
			}
			if(empty($targets) and $this->maxOrphans > 0){
				$this->orphans []= $message;
				if(count($this->orphans) > $this->maxOrphans){
					array_shift($this->orphans);
				}
				$this->emit('unhandled',$message);
			}
		}
		if($qos > 0 and ($manual === false or $duplicate)){
			$confirm();
		}
	}
	private function complete(int $id,? \Throwable $error) : void {
		$entry = $this->pending[$id] ?? null;
		if(is_null($entry) === false){
			unset($this->pending[$id]);
			$entry->done = true;
			$entry->error = $error;
			$entry->waiter->wakeAll();
			$this->slots->wake();
		}
	}
	private function exchange(int $type,string $body) : Packet {
		$id = $this->identifier();
		$waiter = new Waiters();
		$this->acks[$id] = $waiter;
		try {
			$this->connection()->write(Packet::build($type,2,pack('n',$id).$body));
			$this->sent = microtime(true);
			return $waiter->wait($this->ackTimeout);
		} finally {
			unset($this->acks[$id]);
		}
	}
	private function filter(Subscription $subscription) : string {
		$properties = $this->version === 5 ? Packet::properties(is_null($subscription->id) ? array() : array('subscriptionIdentifier'=>$subscription->id)) : strval(null);
		return $properties.Packet::string($subscription->topic).chr($subscription->state['options']);
	}
	private function identifier() : int {
		for($i = 0;$i < 65535;$i++){
			$this->packet = $this->packet % 65535 + 1;
			if(array_key_exists($this->packet,$this->pending) === false and array_key_exists($this->packet,$this->acks) === false){
				return $this->packet;
			}
		}
		throw new MessagingError('No packet identifier is free');
	}
	private function alive() : void {
		$connection = $this->connection;
		if($this->connected === false or is_null($connection) or $this->keepAlive <= 0){
			return;
		}
		$now = microtime(true);
		if($now - $this->heard > $this->keepAlive * 1.5){
			$connection->fail(new MessagingError('The server did not answer within the keep alive time',0,null,true));
		} else if($now - min($this->sent,$this->heard) >= $this->keepAlive * 0.5){
			$this->sent = $now;
			async(static function() use($connection) : void {
				try {
					$connection->write(Packet::build(Packet::PINGREQ,0,strval(null)));
				} catch(\Throwable){
				}
			})->ignore();
		}
	}
	public static function read(Connection $connection,? float $timeout = null) : ? Packet {
		if($connection->buffered() === 0 and $connection->fill($timeout) === false){
			return null;
		}
		$head = ord($connection->read(1,$timeout));
		$length = 0;
		for($shift = 0;;$shift += 7){
			if($shift > 21){
				throw new MessagingError('The packet length can not be read',0,null,true);
			}
			$byte = ord($connection->read(1,$timeout));
			$length |= ($byte & 0x7f) << $shift;
			if(($byte & 0x80) === 0){
				break;
			}
		}
		return new Packet($head >> 4,$head & 0x0f,$length > 0 ? $connection->read($length,$timeout) : strval(null));
	}
}

?>