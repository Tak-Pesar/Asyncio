<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Messaging\Amqp\Buffer;

use Tak\Asyncio\Messaging\Amqp\Channel;

use Tak\Asyncio\Errors\ClosedError;

use function Tak\Asyncio\async;

final class Amqp extends Session {
	public const array SCHEMES = array('amqp');
	public const array SECURE = array('amqps');
	public const int PORT = 5672;
	public const int FRAME_LIMIT = 1 << 27;

	private array $channels = array();
	private array $topology = array();
	private array $names = array();
	private array $properties = array();
	private ? Channel $default = null;
	private bool $recovering = false;
	private bool $blocked = false;
	private float $sent = 0;
	private float $heard = 0;
	private ? string $beat = null;
	private Waiters $recovered;

	public function __construct(string | array $servers = 'amqp://guest:guest@127.0.0.1:5672/',private ? string $user = null,private ? string $password = null,private ? string $vhost = null,private int $heartbeat = 60,private int $frameMax = 131072,private int $channelMax = 2047,private ? string $name = null,private float $timeout = 30,private bool $confirms = false,private int $prefetch = 0,? Connector $connector = null,? TlsContext $tls = null,float $connectTimeout = 10,bool $reconnect = true,int $maxReconnects = -1,float $reconnectDelay = 0.25,float $maxReconnectDelay = 15){
		parent::__construct($servers,$connector,$tls,$connectTimeout,$reconnect,$maxReconnects,$reconnectDelay,$maxReconnectDelay);
		$this->recovered = new Waiters();
		$this->counters += array('channels'=>0,'recoveries'=>0);
	}
	public function channel() : Channel {
		$this->ready();
		for($id = 1;$id <= $this->channelMax;$id++){
			if(array_key_exists($id,$this->channels) === false){
				$channel = new Channel($this,$id);
				$this->channels[$id] = $channel;
				try {
					$channel->open();
				} catch(\Throwable $error){
					unset($this->channels[$id]);
					throw $error;
				}
				$this->counters['channels']++;
				return $channel;
			}
		}
		throw new MessagingError('No channel is free , the server allows '.$this->channelMax.' channels');
	}
	public function publish(string $topic,string $body,array $headers = array(),string $exchange = '',bool $mandatory = false,bool $persistent = false,array $properties = array(),float $timeout = 0) : mixed {
		$this->main()->publish($exchange,$topic,$body,$headers,$properties,$mandatory,$persistent,$timeout);
		$this->counters['published']++;
		return null;
	}
	public function subscribe(string $topic,? callable $handler = null,bool $noAck = false,bool $declare = true,bool $durable = false,bool $exclusive = false,array $arguments = array(),int $capacity = 1024) : Subscription {
		$channel = $this->main();
		$declare and $channel->queueDeclare($topic,$durable,false,false,false,$arguments);
		return $channel->consume($topic,$handler,$noAck,$exclusive,strval(null),array(),$capacity);
	}
	public function exchangeDeclare(string $name,string $type = 'direct',bool $durable = false,bool $autoDelete = false,bool $internal = false,bool $passive = false,array $arguments = array()) : void {
		$this->main()->exchangeDeclare($name,$type,$durable,$autoDelete,$internal,$passive,$arguments);
	}
	public function exchangeDelete(string $name,bool $ifUnused = false) : void {
		$this->main()->exchangeDelete($name,$ifUnused);
	}
	public function queueDeclare(string $name = '',bool $durable = false,bool $exclusive = false,bool $autoDelete = false,bool $passive = false,array $arguments = array()) : array {
		return $this->main()->queueDeclare($name,$durable,$exclusive,$autoDelete,$passive,$arguments);
	}
	public function queueBind(string $queue,string $exchange,string $routingKey = '',array $arguments = array()) : void {
		$this->main()->queueBind($queue,$exchange,$routingKey,$arguments);
	}
	public function queueUnbind(string $queue,string $exchange,string $routingKey = '',array $arguments = array()) : void {
		$this->main()->queueUnbind($queue,$exchange,$routingKey,$arguments);
	}
	public function queuePurge(string $queue) : int {
		return $this->main()->queuePurge($queue);
	}
	public function queueDelete(string $queue,bool $ifUnused = false,bool $ifEmpty = false) : int {
		return $this->main()->queueDelete($queue,$ifUnused,$ifEmpty);
	}
	public function get(string $queue,bool $noAck = false) : ? Message {
		return $this->main()->get($queue,$noAck);
	}
	public function qos(int $count,int $size = 0,bool $global = false) : void {
		$this->main()->qos($count,$size,$global);
	}
	public function main() : Channel {
		if(is_null($this->default) or $this->default->isClosed()){
			$this->default = null;
			$channel = $this->channel();
			$this->prefetch > 0 and $channel->qos($this->prefetch);
			$this->confirms and $channel->confirmSelect();
			$this->default = $channel;
		}
		return $this->default;
	}
	public function getServerProperties() : array {
		return $this->properties;
	}
	public function getFrameMax() : int {
		return $this->frameMax;
	}
	public function getTimeout() : float {
		return $this->timeout;
	}
	public function isBlocked() : bool {
		return $this->blocked;
	}
	public function getStats() : array {
		return $this->counters + array('connected'=>$this->isConnected(),'open'=>count($this->channels),'blocked'=>$this->blocked,'heartbeat'=>$this->heartbeat,'frameMax'=>$this->frameMax);
	}
	public function ready() : void {
		$this->connection();
		while($this->recovering){
			$this->recovered->wait($this->timeout);
			$this->connection();
		}
	}
	public function write(string $frames) : void {
		$connection = $this->connection ?? throw new ClosedError('The connection is not available'.(is_null($this->failure) ? strval(null) : ' : '.$this->failure->getMessage()),0,$this->failure);
		$connection->write($frames);
		$this->sent = microtime(true);
	}
	public function remember(string $key,array $call,? string $name = null) : void {
		unset($this->topology[$key]);
		$this->topology[$key] = $call + array(2=>$name);
	}
	public function forget(string $key) : void {
		unset($this->topology[$key]);
		if(str_starts_with($key,'queue ')){
			$queue = substr($key,6);
			foreach(array_keys($this->topology) as $other){
				if(str_starts_with($other,'bind '.$queue.chr(0))){
					unset($this->topology[$other]);
				}
			}
		}
	}
	public function release(Channel $channel) : void {
		if(($this->channels[$channel->id] ?? null) === $channel){
			unset($this->channels[$channel->id]);
		}
	}
	public function report(\Throwable $error) : null {
		$this->emit('error',$error);
		return null;
	}
	protected function handshake(Connection $connection,array $server) : void {
		$timeout = $this->connectTimeout;
		$connection->write("AMQP\x00\x00\x09\x01",$timeout);
		$start = $this->expect($connection,array('10.10'),$timeout,'The server did not start the connection , it may not speak AMQP 0-9-1');
		$start->octet();
		$start->octet();
		$properties = $start->fields();
		$mechanisms = explode(chr(32),$start->blob());
		$user = $this->user ?? $server['user'] ?? 'guest';
		$password = $this->password ?? $server['password'] ?? 'guest';
		if(in_array('PLAIN',$mechanisms,true)){
			$mechanism = 'PLAIN';
			$response = chr(0).$user.chr(0).$password;
		} else if(in_array('AMQPLAIN',$mechanisms,true)){
			$mechanism = 'AMQPLAIN';
			$response = substr(Buffer::table(array('LOGIN'=>$user,'PASSWORD'=>$password)),4);
		} else {
			throw new MessagingError('The server offers no supported authentication mechanism : '.implode(' , ',$mechanisms));
		}
		$client = array('product'=>'Asyncio','platform'=>'PHP '.PHP_VERSION,'version'=>'1.0.0','capabilities'=>array('publisher_confirms'=>true,'consumer_cancel_notify'=>true,'exchange_exchange_bindings'=>true,'basic.nack'=>true,'connection.blocked'=>true,'authentication_failure_close'=>true)) + (is_null($this->name) ? array() : array('connection_name'=>$this->name));
		$connection->write(Buffer::method(0,10,11,Buffer::table($client).Buffer::shortstr($mechanism).Buffer::longstr($response).Buffer::shortstr('en_US')),$timeout);
		try {
			$tune = $this->expect($connection,array('10.30'),$timeout,'The server closed the connection during authentication , the credentials may be wrong');
		} catch(ClosedError $error){
			throw new MessagingError('The server closed the connection during authentication , the credentials may be wrong',403,$error);
		}
		$channelMax = $tune->short();
		$frameMax = $tune->long();
		$heartbeat = $tune->short();
		$this->channelMax = ($channelMax === 0 or $this->channelMax === 0) ? max($channelMax,$this->channelMax) ?: 65535 : min($channelMax,$this->channelMax);
		$this->frameMax = max(4096,($frameMax === 0 or $this->frameMax === 0) ? max($frameMax,$this->frameMax) ?: 131072 : min($frameMax,$this->frameMax));
		$this->heartbeat = ($heartbeat === 0 or $this->heartbeat === 0) ? max($heartbeat,$this->heartbeat) : min($heartbeat,$this->heartbeat);
		$vhost = $this->vhost ?? ($server['path'] === strval(null) ? chr(47) : $server['path']);
		$connection->write(Buffer::method(0,10,31,pack('nNn',$this->channelMax,$this->frameMax,$this->heartbeat)).Buffer::method(0,10,40,Buffer::shortstr($vhost).Buffer::shortstr(strval(null)).Buffer::bits(false)),$timeout);
		$this->expect($connection,array('10.41'),$timeout,'The server did not open the virtual host '.$vhost);
		$this->properties = $properties;
		$this->blocked = false;
		$this->sent = $this->heard = microtime(true);
	}
	protected function restore() : void {
		$this->recovering = true;
	}
	protected function goodbye(Connection $connection) : void {
		$connection->write(Buffer::method(0,10,50,pack('n',200).Buffer::shortstr('Normal shutdown').pack('nn',0,0)),1);
	}
	protected function lost(\Throwable $error,bool $final) : void {
		foreach($this->channels as $channel){
			$final ? $channel->shutdown($error,$error instanceof ClosedError and $this->failure === null) : $channel->interrupt($error);
		}
		if($final){
			if(is_null($this->beat) === false){
				Loop::cancel($this->beat);
				$this->beat = null;
			}
			$this->channels = array();
			$this->recovering = false;
			$this->recovered->fail($error);
		}
	}
	protected function loop(Connection $connection) : void {
		if(is_null($this->beat) and $this->heartbeat > 0){
			$reference = \WeakReference::create($this);
			$this->beat = Loop::unreference(Loop::repeat(max(0.05,$this->heartbeat / 4),static function() use($reference) : void {
				$reference->get()?->alive();
			}));
		}
		if($this->recovering){
			async($this->recover(...),$connection)->ignore();
		}
		while(true){
			if($connection->buffered() === 0 and $connection->fill() === false){
				return;
			}
			list($type,$channel,$payload) = self::frame($connection);
			$this->heard = microtime(true);
			if($type === Buffer::HEARTBEAT){
				continue;
			}
			if($channel !== 0){
				$target = $this->channels[$channel] ?? null;
				if($type === Buffer::BODY or $type === Buffer::HEADER){
					$this->counters['received'] += intval($type === Buffer::HEADER);
				}
				$target?->receive($type,$payload);
				continue;
			}
			$buffer = new Buffer($payload);
			$key = $buffer->short().chr(46).$buffer->short();
			if($key === '10.50'){
				$code = $buffer->short();
				$text = $buffer->text();
				try {
					$connection->write(Buffer::method(0,10,51),1);
				} catch(\Throwable){
				}
				$retryable = in_array($code,array(320,541,504,506),true);
				throw new MessagingError('The server closed the connection : '.$text,$retryable ? $code : -$code,null,$retryable);
			} else if($key === '10.60'){
				$this->blocked = true;
				$this->emit('blocked',$buffer->text());
			} else if($key === '10.61'){
				$this->blocked = false;
				foreach($this->channels as $open){
					$open->wake();
				}
				$this->emit('unblocked');
			} else if($key === '10.51'){
				return;
			}
		}
	}
	public static function frame(Connection $connection,? float $timeout = null) : array {
		$header = unpack('Ctype/nchannel/Nsize',$connection->read(7,$timeout));
		$payload = $connection->read($header['size'] + 1,$timeout);
		if(ord($payload[$header['size']]) !== 0xce){
			throw new MessagingError('The frame does not end correctly',0,null,true);
		}
		return array($header['type'],$header['channel'],substr($payload,0,-1));
	}
	private function expect(Connection $connection,array $methods,float $timeout,string $message) : Buffer {
		while(true){
			try {
				list($type,$channel,$payload) = self::frame($connection,$timeout);
			} catch(\LengthException $error){
				throw new MessagingError($message,0,$error);
			}
			if($type !== Buffer::METHOD){
				continue;
			}
			$buffer = new Buffer($payload);
			$key = $buffer->short().chr(46).$buffer->short();
			if(in_array($key,$methods,true)){
				return $buffer;
			} else if($key === '10.50'){
				$code = $buffer->short();
				$text = $buffer->text();
				throw new MessagingError('The server refused the connection : '.$text,$code,null,in_array($code,array(320,541),true));
			}
		}
	}
	private function recover(Connection $connection) : void {
		try {
			$names = array();
			if(empty($this->topology) === false){
				$id = $this->channelMax;
				while(array_key_exists($id,$this->channels)){
					$id--;
				}
				$temporary = new Channel($this,$id);
				$this->channels[$id] = $temporary;
				$temporary->open(true);
				$topology = array();
				foreach($this->topology as $key => list($method,$arguments,$name)){
					if($method === 'queueBind' and array_key_exists($arguments[0],$names)){
						$key = 'bind '.$names[$arguments[0]].substr($key,5 + strlen($arguments[0]));
						$arguments[0] = $names[$arguments[0]];
					}
					$result = $temporary->replay($method,$arguments);
					if($method === 'queueDeclare' and is_null($name) === false and $result !== $name){
						$names[$name] = $result;
						$key = 'queue '.$result;
						$name = $result;
					}
					$topology[$key] = array($method,$arguments,$name);
				}
				$this->topology = $topology;
				$temporary->close(true);
			}
			foreach($this->channels as $channel){
				$channel->restore($names);
			}
			$this->names = $names + $this->names;
			$this->counters['recoveries']++;
			$this->recovering = false;
			$this->recovered->wakeAll();
			$this->emit('recover',$names);
		} catch(\Throwable $error){
			$this->recovering = false;
			$this->recovered->wakeAll();
			$connection->fail(new MessagingError('The channels could not be restored : '.$error->getMessage(),0,$error,true));
		}
	}
	private function alive() : void {
		$connection = $this->connection;
		if($this->connected === false or is_null($connection) or $this->heartbeat <= 0){
			return;
		}
		$now = microtime(true);
		if($now - $this->heard > $this->heartbeat * 2){
			$connection->fail(new MessagingError('The server sent no heartbeat for '.($this->heartbeat * 2).' seconds',0,null,true));
		} else if($now - $this->sent >= $this->heartbeat / 2){
			$this->sent = $now;
			async(static function() use($connection) : void {
				try {
					$connection->write(Buffer::frame(Buffer::HEARTBEAT,0,strval(null)));
				} catch(\Throwable){
				}
			})->ignore();
		}
	}
}

?>