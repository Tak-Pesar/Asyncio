<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Messaging\Nats\JetStream;

use Tak\Asyncio\Errors\ClosedError;

use function Tak\Asyncio\async;

final class Nats extends Session {
	public const array SCHEMES = array('nats','tcp');
	public const array SECURE = array('tls','natss','nats+tls');
	public const int PORT = 4222;
	public const int FRAME_LIMIT = 1 << 26;

	private array $info = array();
	private array $subscriptions = array();
	private array $requests = array();
	private int $sequence = 0;
	private ? string $inbox = null;
	private string $outgoing;
	private bool $flushing = false;
	private int $outstanding = 0;
	private ? string $pinger = null;
	private array $pings = array();
	private Waiters $drained;

	public function __construct(string | array $servers = 'nats://127.0.0.1:4222',private ? string $name = null,private ? string $user = null,private ? string $password = null,private ? string $token = null,private bool $echo = true,private float $pingInterval = 30,private int $maxPings = 2,private int $bufferSize = 8 << 20,private float $requestTimeout = 5,private bool $discover = true,? Connector $connector = null,? TlsContext $tls = null,float $connectTimeout = 10,bool $reconnect = true,int $maxReconnects = -1,float $reconnectDelay = 0.25,float $maxReconnectDelay = 15){
		parent::__construct($servers,$connector,$tls,$connectTimeout,$reconnect,$maxReconnects,$reconnectDelay,$maxReconnectDelay);
		$this->outgoing = strval(null);
		$this->drained = new Waiters();
		$this->counters += array('bytesOut'=>0,'bytesIn'=>0,'requests'=>0);
	}
	public function publish(string $topic,string $body,array $headers = array(),? string $replyTo = null) : mixed {
		self::subject($topic);
		is_null($replyTo) || self::subject($replyTo);
		$this->started || $this->connect();
		if(empty($headers)){
			$frame = 'PUB '.$topic.(is_null($replyTo) ? strval(null) : chr(32).$replyTo).chr(32).strlen($body)."\r\n".$body."\r\n";
			$size = strlen($body);
		} else {
			if(($this->info['headers'] ?? false) === false and $this->connected){
				throw new MessagingError('The server does not support message headers');
			}
			$block = self::encodeHeaders($headers);
			$size = strlen($block) + strlen($body);
			$frame = 'HPUB '.$topic.(is_null($replyTo) ? strval(null) : chr(32).$replyTo).chr(32).strlen($block).chr(32).$size."\r\n".$block.$body."\r\n";
		}
		if($size > intval($this->info['max_payload'] ?? 1 << 20)){
			throw new MessagingError('The message of '.$size.' bytes is larger than the maximum payload of '.intval($this->info['max_payload'] ?? 1 << 20).' bytes');
		}
		$this->send($frame);
		$this->counters['published']++;
		$this->counters['bytesOut'] += $size;
		return null;
	}
	public function subscribe(string $topic,? callable $handler = null,? string $queue = null,int $capacity = 1024,bool $drop = false,int $max = 0) : Subscription {
		self::subject($topic,true);
		is_null($queue) || self::subject($queue);
		$this->started || $this->connect();
		$sid = ++$this->sequence;
		$subscription = new Subscription($topic,$capacity,$drop,function(Subscription $subscription) : void {
			unset($this->subscriptions[$subscription->id]);
			try {
				$this->closed || $this->send('UNSUB '.$subscription->id."\r\n");
			} catch(\Throwable){
			}
		},$sid,array('queue'=>$queue,'max'=>$max,'count'=>0));
		$this->subscriptions[$sid] = $subscription;
		$this->send('SUB '.$topic.(is_null($queue) ? strval(null) : chr(32).$queue).chr(32).$sid."\r\n".($max > 0 ? 'UNSUB '.$sid.chr(32).$max."\r\n" : strval(null)));
		is_null($handler) || $subscription->consume($handler,1,fn(\Throwable $error) : null => $this->emit('error',$error));
		return $subscription;
	}
	public function request(string $topic,string $body = '',array $headers = array(),float $timeout = 0) : Message {
		if(is_null($this->inbox)){
			$this->inbox = '_INBOX.'.bin2hex(random_bytes(11));
			$this->started || $this->connect();
			$this->send('SUB '.$this->inbox.'.* 0'."\r\n");
		}
		$token = base_convert(strval(++$this->sequence),10,36);
		$waiter = new Waiters();
		$this->requests[$token] = $waiter;
		$this->counters['requests']++;
		try {
			$this->publish($topic,$body,$headers,$this->inbox.chr(46).$token);
			$message = $waiter->wait($timeout > 0 ? $timeout : $this->requestTimeout);
		} finally {
			unset($this->requests[$token]);
		}
		if($message->attribute('status') === 503){
			throw new MessagingError('No responders are available for '.$topic,503);
		}
		return $message;
	}
	public function flush(float $timeout = 5) : void {
		$this->connection($timeout);
		$waiter = new Waiters();
		$this->pings []= $waiter;
		$this->send("PING\r\n");
		$waiter->wait($timeout);
	}
	public function drain(float $timeout = 5) : void {
		foreach($this->subscriptions as $subscription){
			$subscription->cancel();
		}
		try {
			$this->flush($timeout);
		} finally {
			$this->close();
		}
	}
	public function jetstream(? string $domain = null,float $timeout = 5) : JetStream {
		return new JetStream($this,is_null($domain) ? '$JS.API' : '$JS.'.$domain.'.API',$timeout);
	}
	public function inbox() : string {
		return '_INBOX.'.bin2hex(random_bytes(11));
	}
	public function getInfo() : array {
		return $this->info;
	}
	public function getStats() : array {
		return $this->counters + array('connected'=>$this->isConnected(),'subscriptions'=>count($this->subscriptions),'pending'=>strlen($this->outgoing),'server'=>$this->info['server_name'] ?? null);
	}
	public static function subject(string $subject,bool $wildcards = false) : string {
		if($subject === strval(null) or preg_match('/[\s\x00-\x1f\x7f]/',$subject) === 1 or str_starts_with($subject,chr(46)) or str_ends_with($subject,chr(46)) or str_contains($subject,'..')){
			throw new MessagingError('The subject '.json_encode($subject).' is not valid');
		}
		if($wildcards === false and (str_contains($subject,chr(42)) or str_contains($subject,chr(62)))){
			throw new MessagingError('The subject '.$subject.' can not contain wildcards');
		}
		return $subject;
	}
	public static function encodeHeaders(array $headers) : string {
		$block = "NATS/1.0\r\n";
		foreach($headers as $name => $values){
			foreach((array) $values as $value){
				if(preg_match('/^[\x21-\x39\x3b-\x7e]+$/',strval($name)) !== 1 or preg_match('/[\r\n]/',strval($value)) === 1){
					throw new MessagingError('The header '.json_encode($name).' is not valid');
				}
				$block .= $name.': '.$value."\r\n";
			}
		}
		return $block."\r\n";
	}
	public static function decodeHeaders(string $block,array & $attributes = array()) : array {
		$headers = array();
		$lines = explode("\r\n",rtrim($block,"\r\n"));
		$status = trim(substr(strval(array_shift($lines)),8));
		if($status !== strval(null)){
			$parts = explode(chr(32),$status,2);
			$attributes['status'] = intval($parts[0]);
			$attributes['description'] = $parts[1] ?? strval(null);
		}
		foreach($lines as $line){
			if(($position = strpos($line,chr(58))) !== false){
				$name = substr($line,0,$position);
				$value = trim(substr($line,$position + 1));
				if(array_key_exists($name,$headers)){
					$headers[$name] = array_merge((array) $headers[$name],array($value));
				} else {
					$headers[$name] = $value;
				}
			}
		}
		return $headers;
	}
	protected function direct(array $server) : bool {
		return false;
	}
	protected function handshake(Connection $connection,array $server) : void {
		$line = $connection->line(1 << 20,$this->connectTimeout);
		if(is_null($line) or str_starts_with($line,'INFO ') === false){
			throw new MessagingError('The server did not send its information',0,null,true);
		}
		$info = json_decode(substr($line,5),true);
		if(is_array($info) === false){
			throw new MessagingError('The server sent information that can not be read',0,null,true);
		}
		$secure = ($server['secure'] or ($info['tls_required'] ?? false));
		if($secure){
			$tls = $this->tls ?? new TlsContext();
			$connection->getSocket()->setupTls(is_null($tls->peerName) ? $tls->withPeerName($server['host']) : $tls,false,$this->connectTimeout);
		}
		$user = $this->user ?? $server['user'];
		$password = $this->password ?? $server['password'];
		$token = $this->token;
		if(is_null($token) and is_null($password) and is_null($user) === false){
			$token = $user;
			$user = null;
		}
		$connect = array_filter(array('verbose'=>false,'pedantic'=>false,'tls_required'=>$secure,'name'=>$this->name,'lang'=>'php','version'=>'1.0.0','protocol'=>1,'echo'=>$this->echo,'headers'=>true,'no_responders'=>true,'user'=>$user,'pass'=>$password,'auth_token'=>$token),static fn(mixed $value) : bool => is_null($value) === false);
		$connection->write('CONNECT '.json_encode($connect,JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)."\r\nPING\r\n",$this->connectTimeout);
		while(true){
			$line = $connection->line(1 << 20,$this->connectTimeout);
			if(is_null($line)){
				throw new MessagingError('The server closed the connection during the handshake',0,null,true);
			} else if(strncasecmp($line,'PONG',4) === 0){
				break;
			} else if(strncasecmp($line,'-ERR',4) === 0){
				$reason = trim(substr($line,4)," '");
				throw new MessagingError('The server refused the connection : '.$reason,-1,null,stripos($reason,'auth') === false);
			} else if(strncasecmp($line,'PING',4) === 0){
				$connection->write("PONG\r\n");
			}
		}
		$this->info = $info;
		$this->learn($info);
		$this->outstanding = 0;
		if(is_null($this->pinger) and $this->pingInterval > 0){
			$reference = \WeakReference::create($this);
			$this->pinger = Loop::unreference(Loop::repeat($this->pingInterval,static function() use($reference) : void {
				$reference->get()?->ping();
			}));
		}
	}
	protected function restore() : void {
		$frame = is_null($this->inbox) ? strval(null) : 'SUB '.$this->inbox.'.* 0'."\r\n";
		foreach($this->subscriptions as $sid => $subscription){
			$frame .= 'SUB '.$subscription->topic.(is_null($subscription->state['queue']) ? strval(null) : chr(32).$subscription->state['queue']).chr(32).$sid."\r\n";
			if($subscription->state['max'] > 0){
				$frame .= 'UNSUB '.$sid.chr(32).max(1,$subscription->state['max'] - $subscription->state['count'])."\r\n";
			}
		}
		$this->outgoing = $frame.$this->outgoing;
		$this->kick();
	}
	protected function goodbye(Connection $connection) : void {
		if($this->outgoing !== strval(null) and $this->flushing === false){
			$data = $this->outgoing;
			$this->outgoing = strval(null);
			$connection->write($data,2);
		}
	}
	protected function lost(\Throwable $error,bool $final) : void {
		$pings = $this->pings;
		$this->pings = array();
		foreach($pings as $waiter){
			$waiter?->fail($error);
		}
		foreach($this->requests as $waiter){
			$waiter->fail($error);
		}
		if($final){
			if(is_null($this->pinger) === false){
				Loop::cancel($this->pinger);
				$this->pinger = null;
			}
			$this->drained->fail($error);
			$subscriptions = $this->subscriptions;
			$this->subscriptions = array();
			foreach($subscriptions as $subscription){
				$subscription->close($error instanceof ClosedError ? null : $error);
			}
		}
	}
	protected function loop(Connection $connection) : void {
		$this->kick();
		while(is_null($line = $connection->line(1 << 16)) === false){
			$operation = strtoupper(strtok($line," \t"));
			if($operation === 'MSG' or $operation === 'HMSG'){
				$arguments = preg_split('/[ \t]+/',trim(substr($line,strlen($operation))));
				$sizes = $operation === 'MSG' ? 1 : 2;
				if(count($arguments) < 2 + $sizes or count($arguments) > 3 + $sizes){
					throw new MessagingError('The server sent a message that can not be read',0,null,true);
				}
				$total = intval(array_pop($arguments));
				$head = $sizes === 2 ? intval(array_pop($arguments)) : 0;
				$data = $connection->read($total + 2);
				$attributes = array('sid'=>intval($arguments[1]));
				$headers = $head > 0 ? self::decodeHeaders(substr($data,0,$head),$attributes) : array();
				$this->counters['received']++;
				$this->counters['bytesIn'] += $total;
				$this->deliver($arguments[0],intval($arguments[1]),$arguments[2] ?? null,substr($data,$head,$total - $head),$headers,$attributes);
			} else if($operation === 'PING'){
				$this->send("PONG\r\n");
			} else if($operation === 'PONG'){
				$this->outstanding = 0;
				array_shift($this->pings)?->wakeAll();
			} else if($operation === '-ERR'){
				$reason = trim(substr($line,4)," '");
				$this->counters['errors']++;
				if(stripos($reason,'authorization') !== false or stripos($reason,'authentication') !== false){
					throw new MessagingError('The server closed the connection : '.$reason,-1);
				} else if(stripos($reason,'permissions violation') !== false or stripos($reason,'invalid') !== false){
					$this->emit('error',new MessagingError($reason));
				} else {
					throw new MessagingError('The server closed the connection : '.$reason,0,null,true);
				}
			} else if($operation === 'INFO'){
				$info = json_decode(substr($line,5),true);
				if(is_array($info)){
					$this->info = $info + $this->info;
					$this->learn($info);
					empty($info['ldm']) || $this->emit('lameduck',$info);
				}
			}
		}
	}
	private function deliver(string $subject,int $sid,? string $reply,string $body,array $headers,array $attributes) : void {
		$replier = is_null($reply) ? null : function(string $body,array $headers) use($reply) : void {
			$this->publish($reply,$body,$headers);
		};
		if($sid === 0){
			$token = substr($subject,intval(strrpos($subject,chr(46))) + 1);
			if(array_key_exists($token,$this->requests)){
				$this->requests[$token]->wake(new Message($subject,$body,$headers,$reply,null,null,false,$attributes,null,$replier));
			}
			return;
		}
		$subscription = $this->subscriptions[$sid] ?? null;
		if(is_null($subscription)){
			return;
		}
		$subscription->push(new Message($subject,$body,$headers,$reply,null,null,false,$attributes,null,$replier));
		if($subscription->state['max'] > 0 and ++$subscription->state['count'] >= $subscription->state['max']){
			unset($this->subscriptions[$sid]);
			$subscription->close();
		}
	}
	private function learn(array $info) : void {
		if($this->discover){
			$known = $this->getServers();
			foreach($info['connect_urls'] ?? array() as $url){
				list($endpoints) = self::parse(strval($url),self::PORT,self::SCHEMES,self::SECURE);
				foreach($endpoints as $endpoint){
					if(in_array($endpoint['host'].chr(58).$endpoint['port'],$known,true) === false){
						$this->servers []= array('secure'=>$this->servers[0]['secure'],'user'=>$this->servers[0]['user'],'password'=>$this->servers[0]['password']) + $endpoint;
						$known []= $endpoint['host'].chr(58).$endpoint['port'];
					}
				}
			}
		}
	}
	private function ping() : void {
		if($this->connected){
			if(++$this->outstanding > $this->maxPings){
				$this->connection?->fail(new MessagingError('The server stopped answering pings',0,null,true));
			} else {
				try {
					$this->pings []= null;
					$this->send("PING\r\n");
				} catch(\Throwable){
				}
			}
		}
	}
	private function send(string $data) : void {
		if($this->closed){
			throw new ClosedError('The client is closed'.(is_null($this->failure) ? strval(null) : ' : '.$this->failure->getMessage()),0,$this->failure);
		}
		while(strlen($this->outgoing) + strlen($data) > $this->bufferSize and $this->outgoing !== strval(null)){
			if($this->connected === false){
				throw new MessagingError('The connection is down and the reconnect buffer of '.$this->bufferSize.' bytes is full',0,$this->failure,true);
			}
			$this->drained->wait(-1);
		}
		$this->outgoing .= $data;
		$this->kick();
	}
	private function kick() : void {
		if($this->connected and $this->flushing === false and $this->outgoing !== strval(null)){
			$this->flushing = true;
			Loop::defer(fn() : mixed => async($this->pump(...))->ignore());
		}
	}
	private function pump() : void {
		try {
			while($this->connected and $this->outgoing !== strval(null)){
				$connection = $this->connection;
				$data = $this->outgoing;
				$this->outgoing = strval(null);
				$this->drained->wakeAll();
				$connection->write($data);
			}
		} catch(\Throwable){
		} finally {
			$this->flushing = false;
		}
	}
}

?>