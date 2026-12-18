<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests\Brokers;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Mqtt;

use Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\Mqtt\Packet;

use Tak\Asyncio\Messaging\Amqp\Buffer as Frame;

use Tak\Asyncio\Messaging\Kafka\Buffer as Wire;

use Tak\Asyncio\Messaging\Kafka\Broker as Node;

use Tak\Asyncio\Messaging\Kafka\Records;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

abstract class Broker {
	public array $log = array();
	public array $failures = array();
	protected Server $server;
	protected array $connections = array();
	protected int $sequence = 0;

	public function __construct(protected ? TlsContext $tls = null,bool $upgrade = false){
		$this->server = Server::listen('127.0.0.1',0,$upgrade ? null : $tls,portable : $upgrade);
		$this->server->start(function(StreamSocket $socket) : void {
			$connection = new Connection($socket,-1,1 << 28);
			$id = ++$this->sequence;
			$this->connections[$id] = $connection;
			try {
				$this->handle($connection,$id);
			} catch(\Throwable $error){
				$this->failures []= $error;
			} finally {
				unset($this->connections[$id]);
				$this->gone($id);
				$connection->close();
			}
		});
	}
	public function getPort() : int {
		return $this->server->getPort();
	}
	public function getConnectionCount() : int {
		return count($this->connections);
	}
	public function drop() : void {
		foreach($this->connections as $connection){
			$connection->close();
		}
	}
	public function close() : void {
		$this->server->close();
		$this->drop();
	}
	abstract protected function handle(Connection $connection,int $id) : void;
	protected function gone(int $id) : void {
	}
}

final class NatsBroker extends Broker {
	public ? array $users = null;
	public ? string $token = null;
	public int $maxPayload = 1 << 20;
	public array $urls = array();
	public array $clients = array();
	public array $streams = array();
	public bool $jetstream = false;
	private int $turn = 0;

	public function __construct(? TlsContext $tls = null){
		parent::__construct($tls,true);
	}
	public function send(string $line) : void {
		foreach($this->connections as $connection){
			$connection->write($line."\r\n");
		}
	}
	public static function matches(string $pattern,string $subject) : bool {
		$parts = explode(chr(46),$pattern);
		$tokens = explode(chr(46),$subject);
		foreach($parts as $index => $part){
			if($part === chr(62)){
				return count($tokens) > $index;
			} else if(array_key_exists($index,$tokens) === false or ($part !== chr(42) and $part !== $tokens[$index])){
				return false;
			}
		}
		return count($parts) === count($tokens);
	}
	protected function handle(Connection $connection,int $id) : void {
		$connection->write('INFO '.json_encode(array('server_id'=>'MOCK','server_name'=>'mock','version'=>'2.10.0','proto'=>1,'headers'=>true,'max_payload'=>$this->maxPayload,'tls_required'=>is_null($this->tls) === false,'auth_required'=>is_null($this->users) === false,'connect_urls'=>$this->urls))."\r\n");
		if(is_null($this->tls) === false){
			$connection->getSocket()->setupTls($this->tls,true,5);
		}
		$this->clients[$id] = array('connection'=>$connection,'subscriptions'=>array(),'options'=>array());
		while(is_null($line = $connection->line(1 << 16)) === false){
			$parts = preg_split('/\s+/',trim($line),3);
			$operation = strtoupper($parts[0]);
			$this->log []= $operation.(in_array($operation,array('SUB','UNSUB','PUB','HPUB'),true) ? chr(32).$parts[1] : strval(null));
			if($operation === 'CONNECT'){
				$options = json_decode(substr(trim($line),8),true);
				$this->clients[$id]['options'] = $options;
				$allowed = ((is_null($this->users) or ($this->users[$options['user'] ?? strval(null)] ?? null) === ($options['pass'] ?? false)) and (is_null($this->token) or ($options['auth_token'] ?? null) === $this->token));
				if($allowed === false){
					$connection->write("-ERR 'Authorization Violation'\r\n");
					return;
				}
			} else if($operation === 'PING'){
				$connection->write("PONG\r\n");
			} else if($operation === 'SUB'){
				$arguments = preg_split('/\s+/',trim(substr(trim($line),4)));
				$this->clients[$id]['subscriptions'][end($arguments)] = array('subject'=>$arguments[0],'queue'=>count($arguments) === 3 ? $arguments[1] : null,'max'=>0,'count'=>0);
			} else if($operation === 'UNSUB'){
				$arguments = preg_split('/\s+/',trim(substr(trim($line),6)));
				if(isset($arguments[1]) and isset($this->clients[$id]['subscriptions'][$arguments[0]])){
					$this->clients[$id]['subscriptions'][$arguments[0]]['max'] = intval($arguments[1]);
				} else {
					unset($this->clients[$id]['subscriptions'][$arguments[0]]);
				}
			} else if($operation === 'PUB' or $operation === 'HPUB'){
				$arguments = preg_split('/\s+/',trim(substr(trim($line),strlen($operation) + 1)));
				$total = intval(array_pop($arguments));
				$head = $operation === 'HPUB' ? intval(array_pop($arguments)) : 0;
				$data = substr($connection->read($total + 2),0,$total);
				if($total > $this->maxPayload){
					$connection->write("-ERR 'Maximum Payload Violation'\r\n");
					return;
				}
				if($this->jetstream === false or $this->stream($arguments[0],$arguments[1] ?? null,substr($data,0,$head),substr($data,$head)) === false){
					$this->route($id,$arguments[0],$arguments[1] ?? null,substr($data,0,$head),substr($data,$head));
				}
			}
		}
	}
	protected function gone(int $id) : void {
		unset($this->clients[$id]);
	}
	private function stream(string $subject,? string $reply,string $headers,string $body) : bool {
		$answer = function(array $data) use($reply) : bool {
			is_null($reply) || $this->route(0,$reply,null,strval(null),json_encode($data));
			return true;
		};
		$missing = static fn(string $what,int $code) : array => array('error'=>array('code'=>404,'err_code'=>$code,'description'=>$what.' not found'));
		$parts = explode(chr(46),$subject);
		if(str_starts_with($subject,'$JS.ACK.')){
			$sequence = intval($parts[5]);
			if(isset($this->streams[$parts[2]]['consumers'][$parts[3]]['pending'][$sequence])){
				if($body === '-NAK'){
					$this->streams[$parts[2]]['consumers'][$parts[3]]['redeliver'] []= $sequence;
				} else if($body !== '+WPI'){
					unset($this->streams[$parts[2]]['consumers'][$parts[3]]['pending'][$sequence]);
				}
				$this->pull($parts[2],$parts[3]);
			}
			return true;
		} else if(str_starts_with($subject,'$JS.API.') === false){
			foreach($this->streams as $name => $stream){
				foreach($stream['config']['subjects'] ?? array() as $pattern){
					if(self::matches($pattern,$subject) === false){
						continue;
					}
					$fields = Nats::decodeHeaders($headers);
					$id = $fields['Nats-Msg-Id'] ?? null;
					if(isset($fields['Nats-Expected-Stream']) and $fields['Nats-Expected-Stream'] !== strval($name)){
						return $answer(array('error'=>array('code'=>400,'err_code'=>10060,'description'=>'expected stream does not match')));
					} else if(isset($fields['Nats-Expected-Last-Sequence']) and intval($fields['Nats-Expected-Last-Sequence']) !== $stream['last']){
						return $answer(array('error'=>array('code'=>400,'err_code'=>10071,'description'=>'wrong last sequence: '.$stream['last'])));
					} else if(is_null($id) === false and array_key_exists($id,$stream['ids'])){
						return $answer(array('stream'=>strval($name),'seq'=>$stream['ids'][$id],'duplicate'=>true));
					}
					$sequence = ++$this->streams[$name]['last'];
					$this->streams[$name]['messages'][$sequence] = array('subject'=>$subject,'headers'=>$headers,'body'=>$body,'time'=>microtime(true));
					is_null($id) || $this->streams[$name]['ids'][$id] = $sequence;
					$answer(array('stream'=>strval($name),'seq'=>$sequence));
					$this->route(0,$subject,null,$headers,$body);
					foreach(array_keys($stream['consumers']) as $consumer){
						$this->pull(strval($name),strval($consumer));
					}
					return true;
				}
			}
			return false;
		}
		$request = json_decode($body,true) ?: array();
		$operation = implode(chr(46),array_slice($parts,2,match(true){ in_array($parts[2],array('STREAM','CONSUMER'),true) === false => 1 , $parts[3] === 'MSG' => 3 , default => 2 }));
		$name = $parts[2] === 'CONSUMER' ? $parts[count($parts) - 2] : end($parts);
		$consumer = end($parts);
		$exists = array_key_exists($name,$this->streams);
		$state = fn() : array => array('config'=>$this->streams[$name]['config'],'created'=>date(DATE_RFC3339),'state'=>array('messages'=>count($this->streams[$name]['messages']),'first_seq'=>intval(array_key_first($this->streams[$name]['messages'])),'last_seq'=>$this->streams[$name]['last'],'consumer_count'=>count($this->streams[$name]['consumers'])));
		if($operation === 'INFO'){
			return $answer(array('type'=>'io.nats.jetstream.api.v1.account_info_response','streams'=>count($this->streams),'consumers'=>array_sum(array_map(static fn(array $entry) : int => count($entry['consumers']),$this->streams)),'limits'=>array('max_streams'=>-1)));
		} else if($operation === 'STREAM.NAMES'){
			return $answer(array('streams'=>array_map(strval(...),array_keys($this->streams)),'total'=>count($this->streams)));
		} else if($operation === 'STREAM.CREATE'){
			if($exists and $this->streams[$name]['config'] != $request){
				return $answer(array('error'=>array('code'=>400,'err_code'=>10058,'description'=>'stream name already in use with a different configuration')));
			}
			$this->streams[$name] ??= array('config'=>$request,'messages'=>array(),'last'=>0,'ids'=>array(),'consumers'=>array());
			return $answer($state());
		} else if($exists === false){
			return $answer($missing('stream',10059));
		}
		$known = array_key_exists($consumer,$this->streams[$name]['consumers']);
		switch($operation){
			case 'STREAM.UPDATE':
				$this->streams[$name]['config'] = $request + $this->streams[$name]['config'];
			case 'STREAM.INFO':
				return $answer($state());
			case 'STREAM.PURGE':
				$purged = count($this->streams[$name]['messages']);
				$this->streams[$name]['messages'] = array();
				return $answer(array('success'=>true,'purged'=>$purged));
			case 'STREAM.DELETE':
				unset($this->streams[$name]);
				return $answer(array('success'=>true));
			case 'STREAM.MSG.GET':
				$sequence = $request['seq'] ?? 0;
				foreach(isset($request['last_by_subj']) ? $this->streams[$name]['messages'] : array() as $index => $message){
					$sequence = $message['subject'] === $request['last_by_subj'] ? $index : $sequence;
				}
				$message = $this->streams[$name]['messages'][$sequence] ?? null;
				return $answer(is_null($message) ? array('error'=>array('code'=>404,'err_code'=>10037,'description'=>'no message found')) : array('message'=>array_filter(array('subject'=>$message['subject'],'seq'=>$sequence,'data'=>base64_encode($message['body']),'hdrs'=>$message['headers'] === strval(null) ? null : base64_encode($message['headers']),'time'=>date(DATE_RFC3339,intval($message['time']))),static fn(mixed $value) : bool => is_null($value) === false)));
			case 'CONSUMER.CREATE':
				$this->streams[$name]['consumers'][$consumer] ??= array('config'=>$request['config'] ?? array(),'next'=>1,'pending'=>array(),'redeliver'=>array(),'delivered'=>0,'waiting'=>array());
				$known = true;
			case 'CONSUMER.INFO':
				if($known === false){
					return $answer($missing('consumer',10014));
				}
				$entry = $this->streams[$name]['consumers'][$consumer];
				return $answer(array('stream_name'=>$name,'name'=>$consumer,'config'=>$entry['config'],'num_pending'=>max(0,$this->streams[$name]['last'] - $entry['next'] + 1),'num_ack_pending'=>count($entry['pending']),'delivered'=>array('consumer_seq'=>$entry['delivered'],'stream_seq'=>$entry['next'] - 1)));
			case 'CONSUMER.DELETE':
				unset($this->streams[$name]['consumers'][$consumer]);
				return $answer($known ? array('success'=>true) : $missing('consumer',10014));
			case 'CONSUMER.MSG.NEXT':
				if($known === false or is_null($reply)){
					return $answer($missing('consumer',10014));
				}
				$ticket = ++$this->turn;
				$this->streams[$name]['consumers'][$consumer]['waiting'][$ticket] = array('reply'=>$reply,'batch'=>intval($request['batch'] ?? 1));
				$this->pull($name,$consumer);
				$expires = ($request['no_wait'] ?? false) ? 0 : intval($request['expires'] ?? 0) / 1e9;
				$expire = function() use($name,$consumer,$ticket,$reply,$expires) : void {
					$expires > 0 and delay($expires);
					if(isset($this->streams[$name]['consumers'][$consumer]['waiting'][$ticket])){
						unset($this->streams[$name]['consumers'][$consumer]['waiting'][$ticket]);
						$this->route(0,$reply,null,$expires > 0 ? "NATS/1.0 408 Request Timeout\r\n\r\n" : "NATS/1.0 404 No Messages\r\n\r\n",strval(null));
					}
				};
				$expires > 0 ? async($expire)->ignore() : $expire();
				return true;
		}
		return $answer(array('error'=>array('code'=>400,'err_code'=>10000,'description'=>'unknown request '.$operation)));
	}
	private function pull(string $name,string $consumer) : void {
		while(empty($this->streams[$name]['consumers'][$consumer]['waiting']) === false){
			$stream = & $this->streams[$name];
			$state = & $stream['consumers'][$consumer];
			$sequence = array_shift($state['redeliver']);
			if(is_null($sequence)){
				while($state['next'] <= $stream['last'] and (array_key_exists($state['next'],$stream['messages']) === false or (isset($state['config']['filter_subject']) and self::matches($state['config']['filter_subject'],$stream['messages'][$state['next']]['subject']) === false))){
					$state['next']++;
				}
				if($state['next'] > $stream['last']){
					return;
				}
				$sequence = $state['next']++;
			}
			$message = $stream['messages'][$sequence] ?? null;
			if(is_null($message)){
				unset($state,$stream);
				continue;
			}
			$state['pending'][$sequence] = ($state['pending'][$sequence] ?? 0) + 1;
			$ticket = array_key_first($state['waiting']);
			$reply = $state['waiting'][$ticket]['reply'];
			$ack = implode(chr(46),array('$JS.ACK',$name,$consumer,$state['pending'][$sequence],$sequence,++$state['delivered'],intval($message['time'] * 1e9),max(0,$stream['last'] - $state['next'] + 1)));
			if(--$state['waiting'][$ticket]['batch'] <= 0){
				unset($state['waiting'][$ticket]);
			}
			unset($state,$stream);
			$this->route(0,$reply,$ack,$message['headers'],$message['body'],$message['subject']);
		}
	}
	private function route(int $origin,string $subject,? string $reply,string $headers,string $body,? string $shown = null) : void {
		$targets = array();
		$groups = array();
		foreach($this->clients as $id => $client){
			foreach($client['subscriptions'] as $sid => $subscription){
				if(self::matches($subscription['subject'],$subject) and ($id !== $origin or ($client['options']['echo'] ?? true))){
					if(is_null($subscription['queue'])){
						$targets []= array($id,$sid);
					} else {
						$groups[$subscription['queue']] []= array($id,$sid);
					}
				}
			}
		}
		foreach($groups as $members){
			$targets []= $members[$this->turn++ % count($members)];
		}
		foreach($targets as list($id,$sid)){
			$frame = $headers === strval(null) ? 'MSG '.($shown ?? $subject).chr(32).$sid.(is_null($reply) ? strval(null) : chr(32).$reply).chr(32).strlen($body)."\r\n".$body."\r\n" : 'HMSG '.($shown ?? $subject).chr(32).$sid.(is_null($reply) ? strval(null) : chr(32).$reply).chr(32).strlen($headers).chr(32).(strlen($headers) + strlen($body))."\r\n".$headers.$body."\r\n";
			try {
				$this->clients[$id]['connection']->write($frame);
			} catch(\Throwable){
			}
			$subscription = & $this->clients[$id]['subscriptions'][$sid];
			if($subscription['max'] > 0 and ++$subscription['count'] >= $subscription['max']){
				unset($this->clients[$id]['subscriptions'][$sid]);
			}
			unset($subscription);
		}
		if(empty($targets) and is_null($reply) === false and ($this->clients[$origin]['options']['no_responders'] ?? false)){
			foreach($this->clients[$origin]['subscriptions'] as $sid => $subscription){
				if(self::matches($subscription['subject'],$reply)){
					$status = "NATS/1.0 503\r\n\r\n";
					$this->clients[$origin]['connection']->write('HMSG '.$reply.chr(32).$sid.chr(32).strlen($status).chr(32).strlen($status)."\r\n".$status."\r\n");
				}
			}
		}
	}
}

final class MqttBroker extends Broker {
	public ? array $users = null;
	public array $properties = array('receiveMaximum'=>64);
	public array $sessions = array();
	public array $retained = array();
	public array $online = array();
	public bool $silent = false;

	protected function handle(Connection $connection,int $id) : void {
		$packet = Mqtt::read($connection,5);
		if(is_null($packet) or $packet->type !== Packet::CONNECT or $packet->text() !== 'MQTT'){
			return;
		}
		$version = $packet->byte();
		$flags = $packet->byte();
		$packet->short();
		$connect = $version === 5 ? $packet->props() : array();
		$client = $packet->text();
		$will = null;
		if($flags & 0x04){
			$properties = $version === 5 ? $packet->props() : array();
			$will = array('topic'=>$packet->text(),'body'=>$packet->text(),'qos'=>$flags >> 3 & 3,'retain'=>boolval($flags & 0x20),'properties'=>$properties);
		}
		$user = $flags & 0x80 ? $packet->text() : null;
		$password = $flags & 0x40 ? $packet->text() : null;
		$this->log []= 'CONNECT '.$client.' v'.$version;
		if(is_null($this->users) === false and ($this->users[strval($user)] ?? null) !== $password){
			$connection->write(Packet::build(Packet::CONNACK,0,chr(0).chr($version === 5 ? 0x86 : 4).($version === 5 ? Packet::properties(array()) : strval(null))));
			return;
		}
		$assigned = $client === strval(null) ? 'assigned-'.$id : null;
		$client = $assigned ?? $client;
		$clean = boolval($flags & 0x02);
		$present = ($clean === false and array_key_exists($client,$this->sessions));
		if($clean or $present === false){
			$this->sessions[$client] = array('subscriptions'=>array(),'queue'=>array(),'inflight'=>array(),'received'=>array(),'packet'=>0);
		}
		if(isset($this->online[$client])){
			$this->online[$client]['connection']->close();
		}
		$this->online[$client] = array('connection'=>$connection,'version'=>$version,'id'=>$id,'will'=>$will,'clean'=>$clean);
		$connection->write(Packet::build(Packet::CONNACK,0,chr(intval($present)).chr(0).($version === 5 ? Packet::properties($this->properties + (is_null($assigned) ? array() : array('assignedClientId'=>$assigned))) : strval(null))));
		foreach($this->sessions[$client]['inflight'] as $packetId => $message){
			$this->transmit($client,$message,$packetId,true);
		}
		$queue = $this->sessions[$client]['queue'];
		$this->sessions[$client]['queue'] = array();
		foreach($queue as $message){
			$this->deliver($client,$message);
		}
		try {
			while(is_null($packet = Mqtt::read($connection)) === false){
				$this->log []= $packet->type;
				if($this->silent){
					continue;
				}
				switch($packet->type){
					case Packet::PUBLISH:
						$qos = $packet->flags >> 1 & 3;
						$topic = $packet->text();
						$packetId = $qos > 0 ? $packet->short() : 0;
						$properties = $version === 5 ? $packet->props() : array();
						$message = array('topic'=>$topic,'body'=>$packet->rest(),'qos'=>$qos,'retain'=>boolval($packet->flags & 1),'properties'=>array_diff_key($properties,array('topicAlias'=>true,'subscriptionIdentifier'=>true)),'origin'=>$client);
						if($qos === 2){
							$duplicate = isset($this->sessions[$client]['received'][$packetId]);
							$this->sessions[$client]['received'][$packetId] = true;
							$duplicate || $this->publish($message);
							$connection->write(Packet::build(Packet::PUBREC,0,pack('n',$packetId)));
						} else {
							$this->publish($message);
							$qos === 1 and $connection->write(Packet::build(Packet::PUBACK,0,pack('n',$packetId)));
						}
						break;
					case Packet::PUBREL:
						$packetId = $packet->short();
						unset($this->sessions[$client]['received'][$packetId]);
						$connection->write(Packet::build(Packet::PUBCOMP,0,pack('n',$packetId)));
						break;
					case Packet::PUBACK:
					case Packet::PUBCOMP:
						unset($this->sessions[$client]['inflight'][$packet->short()]);
						break;
					case Packet::PUBREC:
						$connection->write(Packet::build(Packet::PUBREL,2,pack('n',$packet->short())));
						break;
					case Packet::SUBSCRIBE:
						$packetId = $packet->short();
						$properties = $version === 5 ? $packet->props() : array();
						$codes = strval(null);
						$added = array();
						while($packet->remaining() > 0){
							$filter = $packet->text();
							$options = $packet->byte();
							if(str_starts_with($filter,'forbidden')){
								$codes .= chr($version === 5 ? 0x87 : 0x80);
								continue;
							}
							$this->sessions[$client]['subscriptions'][$filter] = array('qos'=>$options & 3,'noLocal'=>boolval($options & 4),'identifier'=>$properties['subscriptionIdentifier'][0] ?? null);
							$codes .= chr($options & 3);
							($options >> 4 & 3) === 2 || $added []= $filter;
						}
						$connection->write(Packet::build(Packet::SUBACK,0,pack('n',$packetId).($version === 5 ? Packet::properties(array()) : strval(null)).$codes));
						foreach($added as $filter){
							foreach($this->retained as $message){
								if(Packet::matches($filter,$message['topic'])){
									$this->deliver($client,array('retained'=>true) + $message,$filter);
								}
							}
						}
						break;
					case Packet::UNSUBSCRIBE:
						$packetId = $packet->short();
						$version === 5 and $packet->props();
						$codes = strval(null);
						while($packet->remaining() > 0){
							unset($this->sessions[$client]['subscriptions'][$packet->text()]);
							$codes .= chr(0);
						}
						$connection->write(Packet::build(Packet::UNSUBACK,0,pack('n',$packetId).($version === 5 ? Packet::properties(array()).$codes : strval(null))));
						break;
					case Packet::PINGREQ:
						$connection->write(Packet::build(Packet::PINGRESP,0,strval(null)));
						break;
					case Packet::DISCONNECT:
						$this->online[$client]['will'] = null;
						return;
				}
			}
		} finally {
			if(($this->online[$client]['id'] ?? null) === $id){
				$will = $this->online[$client]['will'];
				unset($this->online[$client]);
				if($clean){
					unset($this->sessions[$client]);
				}
				is_null($will) || $this->publish($will + array('origin'=>$client));
			}
		}
	}
	public function publish(array $message) : void {
		if($message['retain'] ?? false){
			if($message['body'] === strval(null)){
				unset($this->retained[$message['topic']]);
			} else {
				$this->retained[$message['topic']] = $message;
			}
		}
		foreach(array_keys($this->sessions) as $client){
			$this->deliver($client,$message);
		}
	}
	private function deliver(string $client,array $message,? string $only = null) : void {
		$session = $this->sessions[$client] ?? null;
		if(is_null($session)){
			return;
		}
		$qos = -1;
		$identifiers = array();
		foreach($session['subscriptions'] as $filter => $subscription){
			if((is_null($only) or $only === $filter) and Packet::matches($filter,$message['topic']) and ($subscription['noLocal'] === false or ($message['origin'] ?? null) !== $client)){
				$qos = max($qos,min($subscription['qos'],$message['qos']));
				is_null($subscription['identifier']) || $identifiers []= $subscription['identifier'];
			}
		}
		if($qos < 0 and isset($message['granted']) === false){
			return;
		}
		$message = array('granted'=>$message['granted'] ?? $qos,'identifiers'=>$message['identifiers'] ?? $identifiers) + $message;
		if(isset($this->online[$client]) === false){
			$message['granted'] > 0 and $this->sessions[$client]['queue'] []= $message;
			return;
		}
		$packetId = 0;
		if($message['granted'] > 0){
			$packetId = $this->sessions[$client]['packet'] = $this->sessions[$client]['packet'] % 65535 + 1;
			$this->sessions[$client]['inflight'][$packetId] = $message;
		}
		$this->transmit($client,$message,$packetId,false);
	}
	private function transmit(string $client,array $message,int $packetId,bool $duplicate) : void {
		$online = $this->online[$client];
		$properties = $online['version'] === 5 ? Packet::properties(($message['properties'] ?? array()) + (empty($message['identifiers']) ? array() : array('subscriptionIdentifier'=>$message['identifiers']))) : strval(null);
		$flags = intval($duplicate) << 3 | $message['granted'] << 1 | intval($message['retained'] ?? false);
		try {
			$online['connection']->write(Packet::build(Packet::PUBLISH,$flags,Packet::string($message['topic']).($message['granted'] > 0 ? pack('n',$packetId) : strval(null)).$properties.$message['body']));
		} catch(\Throwable){
		}
	}
}

final class AmqpBroker extends Broker {
	public ? array $users = array('guest'=>'guest');
	public array $vhosts = array('/');
	public string $mechanisms = 'PLAIN AMQPLAIN';
	public int $frameMax = 131072;
	public int $channelMax = 2047;
	public int $heartbeat = 60;
	public bool $silent = false;
	public array $exchanges = array();
	public array $queues = array();
	public array $clients = array();
	private int $names = 0;

	public function __construct(? TlsContext $tls = null){
		foreach(array(strval(null)=>'direct','amq.direct'=>'direct','amq.fanout'=>'fanout','amq.topic'=>'topic','amq.headers'=>'headers') as $name => $type){
			$this->exchanges[$name] = array('type'=>$type,'bindings'=>array(),'arguments'=>array());
		}
		parent::__construct($tls);
	}
	public static function matches(array $pattern,array $words) : bool {
		if(empty($pattern)){
			return empty($words);
		}
		$head = array_shift($pattern);
		if($head === chr(35)){
			for($skip = 0;$skip <= count($words);$skip++){
				if(self::matches($pattern,array_slice($words,$skip))){
					return true;
				}
			}
			return false;
		}
		return (empty($words) === false and ($head === chr(42) or $head === $words[0]) and self::matches($pattern,array_slice($words,1)));
	}
	public function publish(string $exchange,string $key,string $body,array $properties = array()) : bool {
		$queues = $this->route($exchange,$key,$properties['headers'] ?? array());
		foreach($queues as $queue){
			$this->enqueue($queue,array('exchange'=>$exchange,'key'=>$key,'properties'=>$properties,'body'=>$body,'redelivered'=>false));
		}
		return empty($queues) === false;
	}
	public function block(? string $reason) : void {
		foreach($this->clients as $client){
			$client['connection']->write(is_null($reason) ? Frame::method(0,10,61) : Frame::method(0,10,60,Frame::shortstr($reason)));
		}
	}
	public function flow(bool $active) : void {
		foreach($this->clients as $client){
			foreach(array_keys($client['channels']) as $number){
				$client['connection']->write(Frame::method($number,20,20,Frame::bits($active)));
			}
		}
	}
	public function shut(int $code,string $text) : void {
		foreach($this->clients as $client){
			$client['connection']->write(Frame::method(0,10,50,pack('n',$code).Frame::shortstr($text).pack('nn',0,0)));
		}
	}
	public function count(string $queue) : int {
		return count($this->queues[$queue]['messages'] ?? array());
	}
	public function unacked() : int {
		$total = 0;
		foreach($this->clients as $client){
			foreach($client['channels'] as $channel){
				$total += count($channel['unacked'] ?? array());
			}
		}
		return $total;
	}
	protected function handle(Connection $connection,int $id) : void {
		if($connection->read(8,5) !== "AMQP\x00\x00\x09\x01"){
			$connection->write("AMQP\x00\x00\x09\x01");
			return;
		}
		$connection->write(Frame::method(0,10,10,chr(0).chr(9).Frame::table(array('product'=>'Mock','version'=>'3.13.0','capabilities'=>array('publisher_confirms'=>true,'basic.nack'=>true,'consumer_cancel_notify'=>true,'connection.blocked'=>true,'exchange_exchange_bindings'=>true))).Frame::longstr($this->mechanisms).Frame::longstr('en_US')));
		$start = $this->expect($connection,'10.11');
		$properties = $start->fields();
		$mechanism = $start->text();
		$response = $start->blob();
		if($mechanism === 'PLAIN'){
			list(,$user,$password) = explode(chr(0),$response) + array(null,null,null);
		} else {
			$login = (new Frame(Frame::longstr($response)))->fields();
			list($user,$password) = array($login['LOGIN'] ?? null,$login['PASSWORD'] ?? null);
		}
		$this->log []= 'login '.$mechanism.chr(32).$user;
		if(is_null($this->users) === false and ($this->users[strval($user)] ?? null) !== $password){
			$connection->write(Frame::method(0,10,50,pack('n',403).Frame::shortstr('ACCESS_REFUSED - Login was refused using authentication mechanism '.$mechanism).pack('nn',10,11)));
			return;
		}
		$connection->write(Frame::method(0,10,30,pack('nNn',$this->channelMax,$this->frameMax,$this->heartbeat)));
		$tune = $this->expect($connection,'10.31');
		$tune->short();
		$frameMax = $tune->long();
		$open = $this->expect($connection,'10.40');
		$vhost = $open->text();
		if(in_array($vhost,$this->vhosts,true) === false){
			$connection->write(Frame::method(0,10,50,pack('n',530).Frame::shortstr('NOT_ALLOWED - vhost '.$vhost.' not found').pack('nn',10,40)));
			return;
		}
		$connection->write(Frame::method(0,10,41,Frame::shortstr(strval(null))));
		$this->clients[$id] = array('connection'=>$connection,'channels'=>array(),'closing'=>array(),'frameMax'=>$frameMax ?: $this->frameMax,'properties'=>$properties,'vhost'=>$vhost,'heartbeat'=>$tune->short());
		if($this->clients[$id]['heartbeat'] > 0){
			$this->clients[$id]['timer'] = Loop::repeat($this->clients[$id]['heartbeat'] / 2,function() use($connection) : void {
				async(function() use($connection) : void {
					try {
						($this->silent or $connection->isClosed()) || $connection->write(Frame::frame(Frame::HEARTBEAT,0,strval(null)));
					} catch(\Throwable){
					}
				})->ignore();
			});
		}
		while(true){
			list($type,$number,$payload) = Amqp::frame($connection);
			if($type === Frame::HEARTBEAT){
				$this->log []= 'heartbeat';
				continue;
			} else if($this->silent){
				continue;
			}
			if($type === Frame::METHOD){
				$arguments = new Frame($payload);
				$key = $arguments->short().chr(46).$arguments->short();
				$this->log []= $key;
				if($key === '10.50'){
					$connection->write(Frame::method(0,10,51));
					return;
				} else if($key === '10.51'){
					return;
				} else if(array_key_exists($number,$this->clients[$id]['closing'])){
					if($key === '20.41'){
						unset($this->clients[$id]['closing'][$number]);
					}
				} else if($key === '20.10'){
					$this->clients[$id]['channels'][$number] = array('consumers'=>array(),'unacked'=>array(),'prefetch'=>0,'global'=>false,'tag'=>0,'confirm'=>false,'published'=>0,'tx'=>null,'content'=>null,'active'=>true);
					$connection->write(Frame::method($number,20,11,Frame::longstr(strval(null))));
				} else if(array_key_exists($number,$this->clients[$id]['channels']) === false){
					$connection->write(Frame::method(0,10,50,pack('n',504).Frame::shortstr('CHANNEL_ERROR - expected \'channel.open\'').pack('nn',0,0)));
				} else {
					try {
						$this->perform($id,$number,$key,$arguments);
					} catch(\DomainException $error){
						list($class,$method) = explode(chr(46),$key);
						$this->refuse($id,$number,$error->getCode(),$error->getMessage(),intval($class),intval($method));
					}
				}
			} else if(isset($this->clients[$id]['channels'][$number]['content']) === false){
				continue;
			} else if($type === Frame::HEADER){
				$header = new Frame($payload);
				$header->short();
				$header->short();
				$size = $header->longlong();
				$this->clients[$id]['channels'][$number]['content'] = array('size'=>$size,'properties'=>$header->properties()) + $this->clients[$id]['channels'][$number]['content'];
				$size === 0 and $this->accept($id,$number);
			} else if($type === Frame::BODY){
				$this->clients[$id]['channels'][$number]['content']['body'] .= $payload;
				if(strlen($this->clients[$id]['channels'][$number]['content']['body']) >= $this->clients[$id]['channels'][$number]['content']['size']){
					$this->accept($id,$number);
				}
			}
		}
	}
	protected function gone(int $id) : void {
		foreach(array_keys($this->clients[$id]['channels'] ?? array()) as $number){
			$this->release($id,$number);
		}
		foreach($this->queues as $name => $queue){
			if($queue['owner'] === $id){
				$this->remove(strval($name));
			}
		}
		isset($this->clients[$id]['timer']) and Loop::cancel($this->clients[$id]['timer']);
		unset($this->clients[$id]);
	}
	private function refuse(int $id,int $number,int $code,string $text,int $class,int $method) : void {
		$this->release($id,$number);
		$this->clients[$id]['closing'][$number] = true;
		$this->clients[$id]['connection']->write(Frame::method($number,20,40,pack('n',$code).Frame::shortstr($text).pack('nn',$class,$method)));
	}
	private function expect(Connection $connection,string $key) : Frame {
		while(true){
			list($type,,$payload) = Amqp::frame($connection,5);
			if($type === Frame::METHOD){
				$arguments = new Frame($payload);
				$found = $arguments->short().chr(46).$arguments->short();
				$this->log []= $found;
				if($found === $key){
					return $arguments;
				}
				throw new \RuntimeException('Expected '.$key.' , got '.$found);
			}
		}
	}
	private function perform(int $id,int $number,string $key,Frame $arguments) : void {
		$connection = $this->clients[$id]['connection'];
		$channel = & $this->clients[$id]['channels'][$number];
		$reply = static function(int $class,int $method,string $body = '') use($connection,$number) : void {
			$connection->write(Frame::method($number,$class,$method,$body));
		};
		switch($key){
			case '20.40':
				unset($channel);
				$this->release($id,$number);
				$reply(20,41);
				break;
			case '20.21':
				break;
			case '40.10':
				$arguments->short();
				$name = $arguments->text();
				$type = $arguments->text();
				$passive = $arguments->flag();
				$durable = $arguments->flag();
				$arguments->flag();
				$arguments->flag();
				$arguments->flag();
				$existing = $this->exchanges[$name] ?? null;
				if($passive and is_null($existing)){
					throw new \DomainException('NOT_FOUND - no exchange \''.$name.'\' in vhost \'/\'',404);
				} else if(is_null($existing)){
					if(in_array($type,array('direct','fanout','topic','headers'),true) === false){
						throw new \DomainException('COMMAND_INVALID - unknown exchange type \''.$type.'\'',503);
					}
					$this->exchanges[$name] = array('type'=>$type,'bindings'=>array(),'arguments'=>$arguments->fields(),'durable'=>$durable);
				} else if($passive === false and $existing['type'] !== $type){
					throw new \DomainException('PRECONDITION_FAILED - inequivalent arg \'type\' for exchange \''.$name.'\'',406);
				}
				$reply(40,11);
				break;
			case '40.20':
				$arguments->short();
				$name = $arguments->text();
				if(array_key_exists($name,$this->exchanges) === false){
					throw new \DomainException('NOT_FOUND - no exchange \''.$name.'\' in vhost \'/\'',404);
				} else if($arguments->flag() and empty($this->exchanges[$name]['bindings']) === false){
					throw new \DomainException('PRECONDITION_FAILED - exchange \''.$name.'\' in use',406);
				}
				unset($this->exchanges[$name]);
				foreach($this->exchanges as & $exchange){
					$exchange['bindings'] = array_values(array_filter($exchange['bindings'],static fn(array $binding) : bool => $binding['kind'] !== 'exchange' or $binding['target'] !== $name));
				}
				unset($exchange);
				$reply(40,21);
				break;
			case '40.30':
			case '40.40':
			case '50.20':
			case '50.50':
				$arguments->short();
				$target = $arguments->text();
				$source = $arguments->text();
				$routing = $arguments->text();
				$key === '50.50' || $arguments->flag();
				$table = $arguments->fields();
				$kind = str_starts_with($key,'40.') ? 'exchange' : 'queue';
				if(array_key_exists($source,$this->exchanges) === false){
					throw new \DomainException('NOT_FOUND - no exchange \''.$source.'\' in vhost \'/\'',404);
				} else if(array_key_exists($target,$kind === 'queue' ? $this->queues : $this->exchanges) === false){
					throw new \DomainException('NOT_FOUND - no '.$kind.' \''.$target.'\' in vhost \'/\'',404);
				}
				$this->exchanges[$source]['bindings'] = array_values(array_filter($this->exchanges[$source]['bindings'],static fn(array $binding) : bool => $binding['kind'] !== $kind or $binding['target'] !== $target or $binding['key'] !== $routing or $binding['arguments'] != $table));
				if($key === '40.30' or $key === '50.20'){
					$this->exchanges[$source]['bindings'] []= array('kind'=>$kind,'target'=>$target,'key'=>$routing,'arguments'=>$table);
				}
				$reply(...match($key){ '40.30' => array(40,31) , '40.40' => array(40,51) , '50.20' => array(50,21) , '50.50' => array(50,51) });
				break;
			case '50.10':
				$arguments->short();
				$name = $arguments->text();
				$passive = $arguments->flag();
				$durable = $arguments->flag();
				$exclusive = $arguments->flag();
				$autoDelete = $arguments->flag();
				$arguments->flag();
				$table = $arguments->fields();
				if($name === strval(null)){
					$name = 'amq.gen-'.(++$this->names).chr(45).bin2hex(random_bytes(6));
				}
				$existing = $this->queues[$name] ?? null;
				if($passive and is_null($existing)){
					throw new \DomainException('NOT_FOUND - no queue \''.$name.'\' in vhost \'/\'',404);
				} else if(is_null($existing) === false and is_null($existing['owner']) === false and $existing['owner'] !== $id){
					throw new \DomainException('RESOURCE_LOCKED - cannot obtain exclusive access to locked queue \''.$name.'\' in vhost \'/\'',405);
				} else if(is_null($existing)){
					$this->queues[$name] = array('messages'=>array(),'consumers'=>array(),'turn'=>0,'arguments'=>$table,'durable'=>$durable,'autoDelete'=>$autoDelete,'owner'=>$exclusive ? $id : null);
				} else if($passive === false and $existing['arguments'] != $table){
					throw new \DomainException('PRECONDITION_FAILED - inequivalent arg for queue \''.$name.'\' in vhost \'/\'',406);
				}
				$reply(50,11,Frame::shortstr($name).pack('NN',count($this->queues[$name]['messages']),count($this->queues[$name]['consumers'])));
				break;
			case '50.30':
			case '50.40':
				$arguments->short();
				$name = $arguments->text();
				$queue = $this->queues[$name] ?? throw new \DomainException('NOT_FOUND - no queue \''.$name.'\' in vhost \'/\'',404);
				$count = count($queue['messages']);
				if($key === '50.30'){
					$this->queues[$name]['messages'] = array();
					$reply(50,31,pack('N',$count));
					break;
				}
				if($arguments->flag() and empty($queue['consumers']) === false){
					throw new \DomainException('PRECONDITION_FAILED - queue \''.$name.'\' in vhost \'/\' in use',406);
				} else if($arguments->flag() and $count > 0){
					throw new \DomainException('PRECONDITION_FAILED - queue \''.$name.'\' in vhost \'/\' is not empty',406);
				}
				$this->remove($name);
				$reply(50,41,pack('N',$count));
				break;
			case '60.10':
				$arguments->long();
				$channel['prefetch'] = $arguments->short();
				$channel['global'] = $arguments->flag();
				$reply(60,11);
				foreach($channel['consumers'] as $consumer){
					$this->deliver($consumer['queue']);
				}
				break;
			case '60.20':
				$arguments->short();
				$name = $arguments->text();
				$tag = $arguments->text();
				$arguments->flag();
				$noAck = $arguments->flag();
				$exclusive = $arguments->flag();
				$queue = $this->queues[$name] ?? throw new \DomainException('NOT_FOUND - no queue \''.$name.'\' in vhost \'/\'',404);
				if((is_null($queue['owner']) === false and $queue['owner'] !== $id) or ($queue['exclusive'] ?? false) or ($exclusive and empty($queue['consumers']) === false)){
					throw new \DomainException('ACCESS_REFUSED - queue \''.$name.'\' in vhost \'/\' in exclusive use',403);
				} else if(array_key_exists($tag,$channel['consumers'])){
					throw new \DomainException('NOT_ALLOWED - attempt to reuse consumer tag \''.$tag.'\'',530);
				}
				$tag = $tag === strval(null) ? 'amq.ctag-'.bin2hex(random_bytes(6)) : $tag;
				$channel['consumers'][$tag] = array('queue'=>$name,'noAck'=>$noAck,'unacked'=>0);
				$this->queues[$name]['consumers'] []= array($id,$number,$tag);
				$this->queues[$name]['exclusive'] = $exclusive;
				$reply(60,21,Frame::shortstr($tag));
				$this->deliver($name);
				break;
			case '60.30':
				$tag = $arguments->text();
				$this->detach($id,$number,$tag);
				$reply(60,31,Frame::shortstr($tag));
				break;
			case '60.31':
				break;
			case '60.40':
				$arguments->short();
				$channel['content'] = array('exchange'=>$arguments->text(),'key'=>$arguments->text(),'mandatory'=>$arguments->flag(),'size'=>0,'properties'=>array(),'body'=>strval(null));
				break;
			case '60.70':
				$arguments->short();
				$name = $arguments->text();
				$noAck = $arguments->flag();
				$queue = $this->queues[$name] ?? throw new \DomainException('NOT_FOUND - no queue \''.$name.'\' in vhost \'/\'',404);
				$this->expire($name);
				if(empty($this->queues[$name]['messages'])){
					$reply(60,72,Frame::shortstr(strval(null)));
					break;
				}
				$message = array_shift($this->queues[$name]['messages']);
				$tag = ++$channel['tag'];
				if($noAck === false){
					$channel['unacked'][$tag] = array('queue'=>$name,'message'=>$message,'consumer'=>null);
				}
				$connection->write(Frame::method($number,60,71,pack('J',$tag).Frame::bits($message['redelivered']).Frame::shortstr($message['exchange']).Frame::shortstr($message['key']).pack('N',count($this->queues[$name]['messages']))).Frame::content($number,$message['body'],$message['properties'],$this->clients[$id]['frameMax']));
				break;
			case '60.80':
			case '60.90':
			case '60.120':
				$tag = $arguments->longlong();
				$multiple = ($key !== '60.90' and $arguments->flag());
				$requeue = ($key !== '60.80' and $arguments->flag());
				$tags = array_filter(array_keys($channel['unacked']),static fn(int $unacked) : bool => $unacked === $tag or ($multiple and ($tag === 0 or $unacked <= $tag)));
				if(empty($tags) and $tag !== 0){
					throw new \DomainException('PRECONDITION_FAILED - unknown delivery tag '.$tag,406);
				}
				$settle = function() use($id,$number,$tags,$key,$requeue) : void {
					$touched = $returned = array();
					foreach($tags as $unacked){
						$entry = $this->clients[$id]['channels'][$number]['unacked'][$unacked] ?? null;
						if(is_null($entry)){
							continue;
						}
						unset($this->clients[$id]['channels'][$number]['unacked'][$unacked]);
						if(is_null($entry['consumer']) === false and isset($this->clients[$id]['channels'][$number]['consumers'][$entry['consumer']])){
							$this->clients[$id]['channels'][$number]['consumers'][$entry['consumer']]['unacked']--;
						}
						$touched[$entry['queue']] = true;
						if($key === '60.80'){
							continue;
						} else if($requeue){
							$returned []= $entry;
						} else {
							$this->bury($entry['queue'],$entry['message'],'rejected');
						}
					}
					$this->requeue($returned);
					foreach(array_keys($touched) as $name){
						$this->deliver(strval($name));
					}
				};
				if(is_null($channel['tx'])){
					unset($channel);
					$settle();
				} else {
					$channel['tx'] []= $settle;
				}
				break;
			case '60.110':
				$unacked = $channel['unacked'];
				$channel['unacked'] = array();
				foreach(array_keys($channel['consumers']) as $tag){
					$channel['consumers'][$tag]['unacked'] = 0;
				}
				unset($channel);
				$reply(60,111);
				$this->requeue($unacked);
				break;
			case '85.10':
				$channel['confirm'] = true;
				$reply(85,11);
				break;
			case '90.10':
				$channel['tx'] ??= array();
				$reply(90,11);
				break;
			case '90.20':
			case '90.30':
				if(is_null($channel['tx'])){
					throw new \DomainException('PRECONDITION_FAILED - channel is not transactional',406);
				}
				$operations = $channel['tx'];
				$channel['tx'] = array();
				unset($channel);
				foreach($key === '90.20' ? $operations : array() as $operation){
					$operation();
				}
				$reply(90,$key === '90.20' ? 21 : 31);
				break;
			default:
				throw new \DomainException('NOT_IMPLEMENTED - '.$key,540);
		}
	}
	private function accept(int $id,int $number) : void {
		$channel = & $this->clients[$id]['channels'][$number];
		$content = $channel['content'];
		$channel['content'] = null;
		$connection = $this->clients[$id]['connection'];
		if(array_key_exists($content['exchange'],$this->exchanges) === false){
			unset($channel);
			$this->refuse($id,$number,404,'NOT_FOUND - no exchange \''.$content['exchange'].'\' in vhost \'/\'',60,40);
			return;
		}
		$sequence = $channel['confirm'] ? ++$channel['published'] : 0;
		$publish = function() use($content,$connection,$number,$id,$sequence) : void {
			$routed = $this->publish($content['exchange'],$content['key'],$content['body'],$content['properties']);
			$frames = strval(null);
			if($routed === false and $content['mandatory']){
				$frames .= Frame::method($number,60,50,pack('n',312).Frame::shortstr('NO_ROUTE').Frame::shortstr($content['exchange']).Frame::shortstr($content['key'])).Frame::content($number,$content['body'],$content['properties'],$this->clients[$id]['frameMax']);
			}
			if($sequence > 0){
				$frames .= Frame::method($number,60,str_starts_with($content['key'],'refuse') ? 120 : 80,pack('J',$sequence).Frame::bits(false));
			}
			$frames === strval(null) || $connection->write($frames);
		};
		if(is_null($channel['tx'])){
			unset($channel);
			$publish();
		} else {
			$channel['tx'] []= $publish;
		}
	}
	private function route(string $exchange,string $key,array $headers,array $seen = array()) : array {
		$entry = $this->exchanges[$exchange] ?? null;
		if(is_null($entry) or array_key_exists($exchange,$seen)){
			return array();
		} else if($exchange === strval(null)){
			return array_key_exists($key,$this->queues) ? array($key) : array();
		}
		$seen[$exchange] = true;
		$queues = array();
		foreach($entry['bindings'] as $binding){
			$matched = match($entry['type']){
				'fanout' => true,
				'direct' => $binding['key'] === $key,
				'topic' => self::matches(explode(chr(46),$binding['key']),explode(chr(46),$key)),
				'headers' => self::selects($binding['arguments'],$headers)
			};
			if($matched === false){
				continue;
			}
			foreach($binding['kind'] === 'queue' ? array($binding['target']) : $this->route($binding['target'],$key,$headers,$seen) as $queue){
				$queues[$queue] = true;
			}
		}
		return array_map(strval(...),array_keys($queues));
	}
	private static function selects(array $arguments,array $headers) : bool {
		$any = ($arguments['x-match'] ?? 'all') === 'any';
		$wanted = array_filter($arguments,static fn(string $name) : bool => str_starts_with($name,'x-') === false,ARRAY_FILTER_USE_KEY);
		$hits = count(array_filter($wanted,static fn(mixed $value,string $name) : bool => array_key_exists($name,$headers) and $headers[$name] === $value,ARRAY_FILTER_USE_BOTH));
		return $any ? $hits > 0 : $hits === count($wanted);
	}
	private function enqueue(string $name,array $message) : void {
		if(array_key_exists($name,$this->queues) === false){
			return;
		}
		$ttl = min(array_map(intval(...),array_filter(array($this->queues[$name]['arguments']['x-message-ttl'] ?? null,$message['properties']['expiration'] ?? null),static fn(mixed $value) : bool => is_null($value) === false)) ?: array(-1));
		if($ttl >= 0){
			$message['expires'] = microtime(true) + $ttl / 1000;
			async(function() use($name,$ttl) : void {
				delay($ttl / 1000 + 0.005);
				$this->expire($name);
			})->ignore();
		}
		$this->queues[$name]['messages'] []= $message;
		$limit = $this->queues[$name]['arguments']['x-max-length'] ?? 0;
		while($limit > 0 and count($this->queues[$name]['messages']) > $limit){
			$this->bury($name,array_shift($this->queues[$name]['messages']),'maxlen');
		}
		$this->deliver($name);
	}
	private function expire(string $name) : void {
		$now = microtime(true);
		foreach($this->queues[$name]['messages'] ?? array() as $index => $message){
			if(($message['expires'] ?? INF) <= $now){
				unset($this->queues[$name]['messages'][$index]);
				$this->bury($name,$message,'expired');
			}
		}
		if(array_key_exists($name,$this->queues)){
			$this->queues[$name]['messages'] = array_values($this->queues[$name]['messages']);
		}
	}
	private function bury(string $name,array $message,string $reason) : void {
		$exchange = $this->queues[$name]['arguments']['x-dead-letter-exchange'] ?? null;
		if(is_null($exchange)){
			return;
		}
		$headers = $message['properties']['headers'] ?? array();
		$deaths = $headers['x-death'] ?? array();
		array_unshift($deaths,array('count'=>1,'reason'=>$reason,'queue'=>$name,'exchange'=>$message['exchange'],'routing-keys'=>array($message['key']),'time'=>new \DateTimeImmutable()));
		$headers = array('x-death'=>$deaths,'x-first-death-reason'=>$headers['x-first-death-reason'] ?? $reason,'x-first-death-queue'=>$headers['x-first-death-queue'] ?? $name) + $headers;
		$properties = array('headers'=>$headers) + array_diff_key($message['properties'],array('expiration'=>true));
		$this->publish($exchange,$this->queues[$name]['arguments']['x-dead-letter-routing-key'] ?? $message['key'],$message['body'],$properties);
	}
	private function deliver(string $name) : void {
		while(empty($this->queues[$name]['messages']) === false){
			$this->expire($name);
			$consumers = $this->queues[$name]['consumers'] ?? array();
			$target = null;
			for($i = 0;$i < count($consumers) and is_null($target);$i++){
				list($id,$number,$tag) = $consumers[$this->queues[$name]['turn']++ % count($consumers)];
				$channel = $this->clients[$id]['channels'][$number] ?? null;
				if(is_null($channel) or $channel['active'] === false or array_key_exists($tag,$channel['consumers']) === false){
					continue;
				}
				$used = $channel['global'] ? count($channel['unacked']) : $channel['consumers'][$tag]['unacked'];
				if($channel['consumers'][$tag]['noAck'] or $channel['prefetch'] === 0 or $used < $channel['prefetch']){
					$target = array($id,$number,$tag);
				}
			}
			if(is_null($target) or empty($this->queues[$name]['messages'])){
				return;
			}
			list($id,$number,$tag) = $target;
			$message = array_shift($this->queues[$name]['messages']);
			$channel = & $this->clients[$id]['channels'][$number];
			$delivery = ++$channel['tag'];
			if($channel['consumers'][$tag]['noAck'] === false){
				$channel['unacked'][$delivery] = array('queue'=>$name,'message'=>$message,'consumer'=>$tag);
				$channel['consumers'][$tag]['unacked']++;
			}
			unset($channel);
			try {
				$this->clients[$id]['connection']->write(Frame::method($number,60,60,Frame::shortstr($tag).pack('J',$delivery).Frame::bits($message['redelivered']).Frame::shortstr($message['exchange']).Frame::shortstr($message['key'])).Frame::content($number,$message['body'],$message['properties'],$this->clients[$id]['frameMax']));
			} catch(\Throwable){
			}
		}
	}
	private function detach(int $id,int $number,string $tag) : void {
		$consumer = $this->clients[$id]['channels'][$number]['consumers'][$tag] ?? null;
		unset($this->clients[$id]['channels'][$number]['consumers'][$tag]);
		if(is_null($consumer) === false and array_key_exists($consumer['queue'],$this->queues)){
			$name = $consumer['queue'];
			$this->queues[$name]['consumers'] = array_values(array_filter($this->queues[$name]['consumers'],static fn(array $entry) : bool => $entry !== array($id,$number,$tag)));
			if(empty($this->queues[$name]['consumers'])){
				$this->queues[$name]['exclusive'] = false;
				$this->queues[$name]['autoDelete'] and $this->remove($name);
			}
		}
	}
	private function release(int $id,int $number) : void {
		$channel = $this->clients[$id]['channels'][$number] ?? null;
		if(is_null($channel)){
			return;
		}
		foreach(array_keys($channel['consumers']) as $tag){
			$this->detach($id,$number,strval($tag));
		}
		unset($this->clients[$id]['channels'][$number]);
		$this->requeue($channel['unacked']);
	}
	private function requeue(array $unacked) : void {
		$touched = array();
		foreach(array_reverse($unacked) as $entry){
			if(array_key_exists($entry['queue'],$this->queues)){
				array_unshift($this->queues[$entry['queue']]['messages'],array('redelivered'=>true) + $entry['message']);
				$touched[$entry['queue']] = true;
			}
		}
		foreach(array_keys($touched) as $name){
			$this->deliver(strval($name));
		}
	}
	private function remove(string $name) : void {
		$queue = $this->queues[$name] ?? null;
		unset($this->queues[$name]);
		foreach($this->exchanges as & $exchange){
			$exchange['bindings'] = array_values(array_filter($exchange['bindings'],static fn(array $binding) : bool => $binding['kind'] !== 'queue' or $binding['target'] !== $name));
		}
		unset($exchange);
		foreach($queue['consumers'] ?? array() as list($id,$number,$tag)){
			unset($this->clients[$id]['channels'][$number]['consumers'][$tag]);
			try {
				$this->clients[$id]['connection']->write(Frame::method($number,60,30,Frame::shortstr($tag).Frame::bits(true)));
			} catch(\Throwable){
			}
		}
	}
}

final class KafkaBroker extends Broker {
	public ? array $users = null;
	public array $topics = array();
	public array $groups = array();
	public array $faults = array();
	public array $versions = array();
	public bool $autoCreate = true;
	public int $partitions = 1;
	public int $maxMessageBytes = 1 << 20;
	public float $rebalanceWindow = 1;
	private Waiters $appended;

	public function __construct(? TlsContext $tls = null){
		$this->appended = new Waiters();
		foreach(array(0=>7,1=>10,2=>5,3=>8,8=>7,9=>5,10=>2,11=>5,12=>3,13=>3,14=>3,17=>1,18=>3,19=>4,20=>3,36=>1) as $key => $maximum){
			$this->versions[$key] = array(0,$maximum);
		}
		parent::__construct($tls);
	}
	public function fail(int $api,int $code,int $times = 1) : void {
		for($i = 0;$i < $times;$i++){
			$this->faults[$api] []= $code;
		}
	}
	public function create(string $name,int $partitions = 1) : void {
		$this->topics[$name] = array_fill(0,$partitions,array('start'=>0,'end'=>0,'batches'=>array()));
	}
	public function produce(string $topic,int $partition,array $records,string $compression = 'none') : int {
		return $this->append($topic,$partition,Records::encode($records,$compression))[1];
	}
	public function end(string $topic,int $partition = 0) : int {
		return $this->topics[$topic][$partition]['end'] ?? -1;
	}
	public function committed(string $group,string $topic,int $partition = 0) : int {
		return $this->group($group)->offsets[$topic][$partition] ?? -1;
	}
	public function members(string $group) : array {
		return array_map(strval(...),array_keys($this->group($group)->members));
	}
	public function evict(string $name,? string $member = null) : void {
		$group = $this->group($name);
		foreach(is_null($member) ? array_keys($group->members) : array($member) as $id){
			unset($group->members[$id]);
		}
		$this->rebalance($group);
	}
	public function requests(int $api) : int {
		return count(array_keys($this->log,$api,true));
	}
	protected function handle(Connection $connection,int $id) : void {
		$authenticated = is_null($this->users);
		$mechanism = null;
		while(true){
			$request = new Wire($connection->read(unpack('N',$connection->read(4))[1]));
			$key = $request->readInt16();
			$version = $request->readInt16();
			$correlation = $request->readInt32();
			$client = $request->readString();
			$this->log []= $key;
			if($authenticated === false and in_array($key,array(Node::API_VERSIONS,Node::SASL_HANDSHAKE,Node::SASL_AUTHENTICATE),true) === false){
				return;
			}
			if($version !== (Node::VERSIONS[$key] ?? $version)){
				return;
			}
			$fault = $key === Node::METADATA ? 0 : $this->fault($key);
			if($fault < 0){
				return;
			}
			if($key === Node::SASL_HANDSHAKE){
				$mechanism = strtoupper(strval($request->readString()));
				$body = Wire::int16($mechanism === 'PLAIN' ? 0 : 33).Wire::list(array('PLAIN'),Wire::string(...));
			} else if($key === Node::SASL_AUTHENTICATE){
				list(,$user,$password) = explode(chr(0),strval($request->readBytes())) + array(null,null,null);
				$authenticated = ($mechanism === 'PLAIN' and is_null($this->users) === false and ($this->users[strval($user)] ?? null) === $password);
				$body = $authenticated ? Wire::int16(0).Wire::string(null).Wire::bytes(strval(null)) : Wire::int16(58).Wire::string('Authentication failed: Invalid username or password').Wire::bytes(strval(null));
			} else {
				$body = match($key){
					Node::API_VERSIONS => Wire::int16($fault).Wire::list($this->versions,static fn(array $range,int $api) : string => Wire::int16($api).Wire::int16($range[0]).Wire::int16($range[1])),
					Node::METADATA => $this->metadata($request),
					Node::PRODUCE => $this->store($request,$fault),
					Node::FETCH => $this->fetch($request,$fault),
					Node::LIST_OFFSETS => $this->offsets($request,$fault),
					Node::FIND_COORDINATOR => Wire::int32(0).Wire::int16($fault).Wire::string(null).Wire::int32(1).Wire::string('127.0.0.1').Wire::int32($this->getPort()),
					Node::JOIN_GROUP => $this->join($request,$client,$fault),
					Node::SYNC_GROUP => $this->sync($request,$fault),
					Node::HEARTBEAT => Wire::int32(0).Wire::int16($fault ?: $this->check($this->group(strval($request->readString())),$request->readInt32(),strval($request->readString()))),
					Node::LEAVE_GROUP => $this->leave($request,$fault),
					Node::OFFSET_COMMIT => $this->commit($request,$fault),
					Node::OFFSET_FETCH => $this->position($request,$fault),
					Node::CREATE_TOPICS => $this->make($request,$fault),
					Node::DELETE_TOPICS => $this->delete($request,$fault)
				};
			}
			if(is_null($body) === false){
				$connection->write(Wire::int32(strlen($body) + 4).Wire::int32($correlation).$body);
			}
		}
	}
	private function fault(int $api) : int {
		return empty($this->faults[$api]) ? 0 : array_shift($this->faults[$api]);
	}
	private function group(string $name) : \stdClass {
		return $this->groups[$name] ??= (object) array('generation'=>0,'state'=>'empty','members'=>array(),'joined'=>array(),'assignments'=>array(),'leader'=>null,'protocol'=>null,'offsets'=>array(),'deadline'=>0.0,'waiters'=>new Waiters());
	}
	private function check(\stdClass $group,int $generation,string $member) : int {
		return match(true){
			array_key_exists($member,$group->members) === false => 25,
			$generation !== $group->generation => 22,
			$group->state === 'joining' => 27,
			default => 0
		};
	}
	private function rebalance(\stdClass $group) : void {
		if(empty($group->members) and empty($group->joined)){
			$group->state = 'empty';
		} else if($group->state !== 'joining'){
			$group->state = 'joining';
			$group->deadline = microtime(true) + $this->rebalanceWindow;
		}
		$group->waiters->wakeAll();
	}
	private function append(string $topic,int $partition,string $data) : array {
		if(isset($this->topics[$topic][$partition]) === false){
			return array(3,-1);
		} else if(strlen($data) > $this->maxMessageBytes){
			return array(10,-1);
		}
		$batches = array();
		$end = $first = $this->topics[$topic][$partition]['end'];
		for($offset = 0;$offset + 12 <= strlen($data);$offset += strlen($batch)){
			$batch = substr($data,$offset,12 + unpack('N',$data,$offset + 8)[1]);
			if(strlen($batch) < 61 or ord($batch[16]) !== 2 or hash('crc32c',substr($batch,21),true) !== substr($batch,17,4)){
				return array(2,-1);
			}
			$count = unpack('N',$batch,23)[1] + 1;
			$batches []= array('base'=>$end,'count'=>$count,'data'=>Wire::int64($end).substr($batch,8));
			$end += $count;
		}
		array_push($this->topics[$topic][$partition]['batches'],...$batches);
		$this->topics[$topic][$partition]['end'] = $end;
		$this->appended->wakeAll();
		return array(0,$first);
	}
	private function metadata(Wire $request) : string {
		$count = $request->readInt32();
		$names = array();
		for($i = 0;$i < $count;$i++){
			$names []= strval($request->readString());
		}
		$create = ($request->readInt8() !== 0 and $this->autoCreate);
		$fault = $count === 0 ? 0 : $this->fault(Node::METADATA);
		$topics = Wire::list($count < 0 ? array_map(strval(...),array_keys($this->topics)) : $names,function(string $name) use($create,$fault) : string {
			if($fault === 0 and $create and array_key_exists($name,$this->topics) === false){
				$this->create($name,$this->partitions);
			}
			$partitions = $fault === 0 ? ($this->topics[$name] ?? null) : null;
			return Wire::int16($fault ?: (is_null($partitions) ? 3 : 0)).Wire::string($name).Wire::int8(0).Wire::list($partitions ?? array(),static fn(array $log,int $id) : string => Wire::int16(0).Wire::int32($id).Wire::int32(1).Wire::list(array(1),Wire::int32(...)).Wire::list(array(1),Wire::int32(...)));
		});
		return Wire::int32(0).Wire::list(array(1),fn(int $node) : string => Wire::int32($node).Wire::string('127.0.0.1').Wire::int32($this->getPort()).Wire::string(null)).Wire::string('mock').Wire::int32(1).$topics;
	}
	private function store(Wire $request,int $fault) : ? string {
		$request->readString();
		$acks = $request->readInt16();
		$request->readInt32();
		$topics = $request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Wire $partition) : array => array($partition->readInt32(),strval($partition->readBytes())))));
		$body = Wire::list($topics,fn(array $topic) : string => Wire::string($topic[0]).Wire::list($topic[1],function(array $entry) use($topic,$fault) : string {
			list($code,$base) = $fault === 0 ? $this->append($topic[0],$entry[0],$entry[1]) : array($fault,-1);
			return Wire::int32($entry[0]).Wire::int16($code).Wire::int64($base).Wire::int64(-1);
		})).Wire::int32(0);
		return $acks === 0 ? null : $body;
	}
	private function fetch(Wire $request,int $fault) : string {
		$request->readInt32();
		$deadline = microtime(true) + $request->readInt32() / 1000;
		$request->readInt32();
		$request->readInt32();
		$request->readInt8();
		$topics = $request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Wire $partition) : array => array($partition->readInt32(),$partition->readInt64(),$partition->readInt32()))));
		while(true){
			$found = false;
			$body = Wire::list($topics,fn(array $topic) : string => Wire::string($topic[0]).Wire::list($topic[1],function(array $entry) use($topic,$fault,& $found) : string {
				list($partition,$offset,$limit) = $entry;
				$log = $this->topics[$topic[0]][$partition] ?? null;
				$code = $fault ?: (is_null($log) ? 3 : (($offset < $log['start'] or $offset > $log['end']) ? 1 : 0));
				$data = strval(null);
				foreach($code === 0 ? $log['batches'] : array() as $batch){
					if($batch['base'] + $batch['count'] <= $offset){
						continue;
					} else if($data !== strval(null) and strlen($data) + strlen($batch['data']) > $limit){
						break;
					}
					$data .= $batch['data'];
				}
				$found = ($found or $code !== 0 or $data !== strval(null));
				return Wire::int32($partition).Wire::int16($code).Wire::int64($log['end'] ?? -1).Wire::int64($log['end'] ?? -1).Wire::int32(-1).Wire::bytes($data);
			}));
			$remaining = $deadline - microtime(true);
			if($found or $remaining <= 0){
				return Wire::int32(0).$body;
			}
			try {
				$this->appended->wait($remaining);
			} catch(TimeoutError){
			}
		}
	}
	private function offsets(Wire $request,int $fault) : string {
		$request->readInt32();
		$topics = $request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Wire $partition) : array => array($partition->readInt32(),$partition->readInt64()))));
		return Wire::list($topics,fn(array $topic) : string => Wire::string($topic[0]).Wire::list($topic[1],function(array $entry) use($topic,$fault) : string {
			$log = $this->topics[$topic[0]][$entry[0]] ?? null;
			return Wire::int32($entry[0]).Wire::int16($fault ?: (is_null($log) ? 3 : 0)).Wire::int64(-1).Wire::int64(is_null($log) ? -1 : $log[$entry[1] === -2 ? 'start' : 'end']);
		}));
	}
	private function join(Wire $request,? string $client,int $fault) : string {
		$group = $this->group(strval($request->readString()));
		$request->readInt32();
		$request->readInt32();
		$member = strval($request->readString());
		$request->readString();
		$protocols = array_column($request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),strval($entry->readBytes()))),1,0);
		$known = ($member === strval(null) or array_key_exists($member,$group->members) or array_key_exists($member,$group->joined));
		if($fault !== 0 or $known === false){
			return Wire::int32(0).Wire::int16($fault ?: 25).Wire::int32(-1).Wire::string(strval(null)).Wire::string(strval(null)).Wire::string($member).Wire::list(array(),static fn() : string => strval(null));
		}
		$member = $member === strval(null) ? strval($client).chr(45).bin2hex(random_bytes(8)) : $member;
		$group->joined[$member] = $protocols;
		$this->rebalance($group);
		$round = $group->generation;
		while($group->state === 'joining' and $group->generation === $round){
			$remaining = $group->deadline - microtime(true);
			if(empty(array_diff_key($group->members,$group->joined)) or $remaining <= 0){
				$group->generation++;
				$group->members = $group->joined;
				$group->joined = array();
				$group->assignments = array();
				$group->leader = array_key_exists(strval($group->leader),$group->members) ? $group->leader : strval(array_key_first($group->members));
				$group->protocol = strval(array_key_first(array_intersect_key($group->members[$group->leader],...array_values($group->members))));
				$group->state = 'syncing';
				$group->waiters->wakeAll();
				break;
			}
			try {
				$group->waiters->wait($remaining);
			} catch(TimeoutError){
			}
		}
		if(array_key_exists($member,$group->members) === false){
			return Wire::int32(0).Wire::int16(25).Wire::int32(-1).Wire::string(strval(null)).Wire::string(strval(null)).Wire::string($member).Wire::list(array(),static fn() : string => strval(null));
		}
		$protocol = $group->protocol;
		return Wire::int32(0).Wire::int16(0).Wire::int32($group->generation).Wire::string($protocol).Wire::string($group->leader).Wire::string($member).Wire::list($group->leader === $member ? $group->members : array(),static fn(array $protocols,string $id) : string => Wire::string($id).Wire::bytes($protocols[$protocol]));
	}
	private function sync(Wire $request,int $fault) : string {
		$group = $this->group(strval($request->readString()));
		$generation = $request->readInt32();
		$member = strval($request->readString());
		$assignments = array_column($request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),strval($entry->readBytes()))),1,0);
		$code = $fault ?: $this->check($group,$generation,$member);
		if($code === 0 and $group->leader === $member and $group->state === 'syncing'){
			$group->assignments = $assignments;
			$group->state = 'stable';
			$group->waiters->wakeAll();
		}
		$deadline = microtime(true) + $this->rebalanceWindow * 5;
		while($code === 0 and $group->state === 'syncing' and $group->generation === $generation){
			try {
				$group->waiters->wait(max(0.001,$deadline - microtime(true)));
			} catch(TimeoutError){
				$code = 27;
			}
		}
		$code = $code ?: $this->check($group,$generation,$member);
		return Wire::int32(0).Wire::int16($code).Wire::bytes($code === 0 ? ($group->assignments[$member] ?? strval(null)) : strval(null));
	}
	private function leave(Wire $request,int $fault) : string {
		$group = $this->group(strval($request->readString()));
		$member = strval($request->readString());
		$known = array_key_exists($member,$group->members);
		unset($group->members[$member],$group->joined[$member]);
		$this->rebalance($group);
		return Wire::int32(0).Wire::int16($fault ?: ($known ? 0 : 25));
	}
	private function commit(Wire $request,int $fault) : string {
		$group = $this->group(strval($request->readString()));
		$generation = $request->readInt32();
		$member = strval($request->readString());
		$request->readInt64();
		$topics = $request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Wire $partition) : array => array($partition->readInt32(),$partition->readInt64(),$partition->readString()))));
		$code = $fault ?: ($generation < 0 ? 0 : $this->check($group,$generation,$member));
		$code = ($code === 27 and $group->state === 'joining') ? 0 : $code;
		return Wire::list($topics,static fn(array $topic) : string => Wire::string($topic[0]).Wire::list($topic[1],static function(array $entry) use($topic,$group,$code) : string {
			if($code === 0){
				$group->offsets[$topic[0]][$entry[0]] = $entry[1];
			}
			return Wire::int32($entry[0]).Wire::int16($code);
		}));
	}
	private function position(Wire $request,int $fault) : string {
		$group = $this->group(strval($request->readString()));
		$topics = $request->readList(static fn(Wire $entry) : array => array(strval($entry->readString()),$entry->readList(static fn(Wire $partition) : int => $partition->readInt32())));
		return Wire::list($topics,static fn(array $topic) : string => Wire::string($topic[0]).Wire::list($topic[1],static fn(int $partition) : string => Wire::int32($partition).Wire::int64($group->offsets[$topic[0]][$partition] ?? -1).Wire::string(strval(null)).Wire::int16($fault)));
	}
	private function make(Wire $request,int $fault) : string {
		$topics = $request->readList(static function(Wire $entry) : array {
			$topic = array(strval($entry->readString()),$entry->readInt32(),$entry->readInt16());
			$entry->readList(static fn(Wire $assignment) : array => array($assignment->readInt32(),$assignment->readList(static fn(Wire $replica) : int => $replica->readInt32())));
			$entry->readList(static fn(Wire $config) : array => array($config->readString(),$config->readString()));
			return $topic;
		});
		return Wire::int32(0).Wire::list($topics,function(array $topic) use($fault) : string {
			$code = $fault ?: match(true){
				array_key_exists($topic[0],$this->topics) => 36,
				$topic[1] < 1 => 37,
				$topic[2] !== 1 => 38,
				default => 0
			};
			$code === 0 and $this->create($topic[0],$topic[1]);
			return Wire::string($topic[0]).Wire::int16($code).Wire::string($code === 0 ? null : 'The topic was refused');
		});
	}
	private function delete(Wire $request,int $fault) : string {
		$names = $request->readList(static fn(Wire $entry) : string => strval($entry->readString()));
		return Wire::int32(0).Wire::list($names,function(string $name) use($fault) : string {
			$code = $fault ?: (array_key_exists($name,$this->topics) ? 0 : 3);
			if($code === 0){
				unset($this->topics[$name]);
			}
			return Wire::string($name).Wire::int16($code);
		});
	}
}

?>