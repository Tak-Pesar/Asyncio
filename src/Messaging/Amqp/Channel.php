<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Messaging\Subscription;

use Tak\Asyncio\Messaging\MessagingError;

use Tak\Asyncio\Errors\ClosedError;

final class Channel {
	private bool $open = false;
	private bool $closed = false;
	private int $generation = 0;
	private Mutex $lock;
	private ? \stdClass $pending = null;
	private ? array $content = null;
	private ? array $returned = null;
	private array $consumers = array();
	private array $unconfirmed = array();
	private array $returns = array();
	private ? array $prefetch = null;
	private bool $confirming = false;
	private bool $transactional = false;
	private bool $active = true;
	private int $published = 0;
	private int $tags = 0;
	private Waiters $flow;
	private ? \Throwable $failure = null;

	public function __construct(private Amqp $client,public readonly int $id){
		$this->lock = new Mutex();
		$this->flow = new Waiters();
	}
	public function exchangeDeclare(string $name,string $type = 'direct',bool $durable = false,bool $autoDelete = false,bool $internal = false,bool $passive = false,array $arguments = array()) : void {
		$this->rpc(40,10,pack('n',0).Buffer::shortstr($name).Buffer::shortstr($type).Buffer::bits($passive,$durable,$autoDelete,$internal,false).Buffer::table($arguments),array('40.11'));
		$passive || $this->client->remember('exchange '.$name,array('exchangeDeclare',array($name,$type,$durable,$autoDelete,$internal,false,$arguments)));
	}
	public function exchangeDelete(string $name,bool $ifUnused = false) : void {
		$this->rpc(40,20,pack('n',0).Buffer::shortstr($name).Buffer::bits($ifUnused,false),array('40.21'));
		$this->client->forget('exchange '.$name);
	}
	public function exchangeBind(string $destination,string $source,string $routingKey = '',array $arguments = array()) : void {
		$this->rpc(40,30,pack('n',0).Buffer::shortstr($destination).Buffer::shortstr($source).Buffer::shortstr($routingKey).Buffer::bits(false).Buffer::table($arguments),array('40.31'));
		$this->client->remember('link '.$destination.chr(0).$source.chr(0).$routingKey,array('exchangeBind',array($destination,$source,$routingKey,$arguments)));
	}
	public function exchangeUnbind(string $destination,string $source,string $routingKey = '',array $arguments = array()) : void {
		$this->rpc(40,40,pack('n',0).Buffer::shortstr($destination).Buffer::shortstr($source).Buffer::shortstr($routingKey).Buffer::bits(false).Buffer::table($arguments),array('40.51'));
		$this->client->forget('link '.$destination.chr(0).$source.chr(0).$routingKey);
	}
	public function queueDeclare(string $name = '',bool $durable = false,bool $exclusive = false,bool $autoDelete = false,bool $passive = false,array $arguments = array()) : array {
		$reply = $this->rpc(50,10,pack('n',0).Buffer::shortstr($name).Buffer::bits($passive,$durable,$exclusive,$autoDelete,false).Buffer::table($arguments),array('50.11'));
		$result = array('queue'=>$reply->text(),'messages'=>$reply->long(),'consumers'=>$reply->long());
		$passive || $this->client->remember('queue '.$result['queue'],array('queueDeclare',array($name === strval(null) ? strval(null) : $result['queue'],$durable,$exclusive,$autoDelete,false,$arguments)),$result['queue']);
		return $result;
	}
	public function queueBind(string $queue,string $exchange,string $routingKey = '',array $arguments = array()) : void {
		$this->rpc(50,20,pack('n',0).Buffer::shortstr($queue).Buffer::shortstr($exchange).Buffer::shortstr($routingKey).Buffer::bits(false).Buffer::table($arguments),array('50.21'));
		$this->client->remember('bind '.$queue.chr(0).$exchange.chr(0).$routingKey,array('queueBind',array($queue,$exchange,$routingKey,$arguments)));
	}
	public function queueUnbind(string $queue,string $exchange,string $routingKey = '',array $arguments = array()) : void {
		$this->rpc(50,50,pack('n',0).Buffer::shortstr($queue).Buffer::shortstr($exchange).Buffer::shortstr($routingKey).Buffer::table($arguments),array('50.51'));
		$this->client->forget('bind '.$queue.chr(0).$exchange.chr(0).$routingKey);
	}
	public function queuePurge(string $queue) : int {
		return $this->rpc(50,30,pack('n',0).Buffer::shortstr($queue).Buffer::bits(false),array('50.31'))->long();
	}
	public function queueDelete(string $queue,bool $ifUnused = false,bool $ifEmpty = false) : int {
		$count = $this->rpc(50,40,pack('n',0).Buffer::shortstr($queue).Buffer::bits($ifUnused,$ifEmpty,false),array('50.41'))->long();
		$this->client->forget('queue '.$queue);
		return $count;
	}
	public function qos(int $count,int $size = 0,bool $global = false) : void {
		$this->rpc(60,10,pack('Nn',$size,$count).Buffer::bits($global),array('60.11'));
		$this->prefetch = array($count,$size,$global);
	}
	public function confirmSelect() : void {
		if($this->confirming === false){
			$this->rpc(85,10,Buffer::bits(false),array('85.11'));
			$this->confirming = true;
			$this->published = 0;
		}
	}
	public function txSelect() : void {
		$this->rpc(90,10,strval(null),array('90.11'));
		$this->transactional = true;
	}
	public function txCommit() : void {
		$this->rpc(90,20,strval(null),array('90.21'));
	}
	public function txRollback() : void {
		$this->rpc(90,30,strval(null),array('90.31'));
	}
	public function recover(bool $requeue = true) : void {
		$this->rpc(60,110,Buffer::bits($requeue),array('60.111'));
	}
	public function publish(string $exchange,string $routingKey,string $body,array $headers = array(),array $properties = array(),bool $mandatory = false,bool $persistent = false,float $timeout = 0) : void {
		$this->ready();
		while($this->active === false or $this->client->isBlocked()){
			$this->flow->wait($timeout > 0 ? $timeout : -1);
			$this->ready();
		}
		$properties += array_filter(array('headers'=>empty($headers) ? null : $headers,'deliveryMode'=>$persistent ? 2 : null),static fn(mixed $value) : bool => is_null($value) === false);
		$frames = Buffer::method($this->id,60,40,pack('n',0).Buffer::shortstr($exchange).Buffer::shortstr($routingKey).Buffer::bits($mandatory,false)).Buffer::content($this->id,$body,$properties,$this->client->getFrameMax());
		if($this->confirming === false){
			$this->client->write($frames);
			return;
		}
		$slot = new \stdClass();
		$slot->done = false;
		$slot->error = null;
		$slot->waiter = new Waiters();
		$sequence = ++$this->published;
		$this->unconfirmed[$sequence] = $slot;
		try {
			$this->client->write($frames);
			if($slot->done === false){
				$slot->waiter->wait($timeout > 0 ? $timeout : $this->client->getTimeout());
			}
		} finally {
			unset($this->unconfirmed[$sequence]);
		}
		if(is_null($slot->error) === false){
			throw $slot->error;
		}
	}
	public function consume(string $queue,? callable $handler = null,bool $noAck = false,bool $exclusive = false,string $consumerTag = '',array $arguments = array(),int $capacity = 1024) : Subscription {
		$tag = $consumerTag === strval(null) ? 'asyncio-'.$this->id.chr(45).(++$this->tags).chr(45).bin2hex(random_bytes(4)) : $consumerTag;
		$subscription = new Subscription($queue,$capacity,false,function(Subscription $subscription) : void {
			unset($this->consumers[$subscription->id]);
			if($this->open and $this->client->isConnected()){
				try {
					$this->rpc(60,30,Buffer::shortstr(strval($subscription->id)).Buffer::bits(false),array('60.31'));
				} catch(\Throwable){
				}
			}
		},$tag,array('queue'=>$queue,'noAck'=>$noAck,'exclusive'=>$exclusive,'arguments'=>$arguments));
		$this->consumers[$tag] = $subscription;
		try {
			$this->rpc(60,20,pack('n',0).Buffer::shortstr($queue).Buffer::shortstr($tag).Buffer::bits(false,$noAck,$exclusive,false).Buffer::table($arguments),array('60.21'));
		} catch(\Throwable $error){
			unset($this->consumers[$tag]);
			$subscription->close();
			throw $error;
		}
		is_null($handler) || $subscription->consume($handler,1,fn(\Throwable $error) : null => $this->client->report($error));
		return $subscription;
	}
	public function get(string $queue,bool $noAck = false) : ? Message {
		$reply = $this->rpc(60,70,pack('n',0).Buffer::shortstr($queue).Buffer::bits($noAck),array('60.71','60.72'));
		return $reply instanceof Message ? $reply : null;
	}
	public function ack(int $tag,bool $multiple = false) : void {
		$this->ready();
		$this->client->write(Buffer::method($this->id,60,80,pack('J',$tag).Buffer::bits($multiple)));
	}
	public function nack(int $tag,bool $multiple = false,bool $requeue = true) : void {
		$this->ready();
		$this->client->write(Buffer::method($this->id,60,120,pack('J',$tag).Buffer::bits($multiple,$requeue)));
	}
	public function reject(int $tag,bool $requeue = true) : void {
		$this->ready();
		$this->client->write(Buffer::method($this->id,60,90,pack('J',$tag).Buffer::bits($requeue)));
	}
	public function onReturn(\Closure $listener) : static {
		$this->returns []= $listener;
		return $this;
	}
	public function isOpen() : bool {
		return $this->open and $this->closed === false;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function isConfirming() : bool {
		return $this->confirming;
	}
	public function getConsumerCount() : int {
		return count($this->consumers);
	}
	public function getFailure() : ? \Throwable {
		return $this->failure;
	}
	public function close(bool $internal = false) : void {
		if($this->closed === false){
			try {
				if($this->open and $this->client->isConnected()){
					$this->rpc(20,40,pack('n',200).Buffer::shortstr('Normal shutdown').pack('nn',0,0),array('20.41'),$internal);
				}
			} catch(\Throwable){
			} finally {
				$this->shutdown(new ClosedError('The channel was closed'),true);
			}
		}
	}
	public function open(bool $internal = false) : void {
		$this->rpc(20,10,Buffer::shortstr(strval(null)),array('20.11'),$internal,true);
		$this->open = true;
		$this->active = true;
		$this->generation++;
	}
	public function restore(array $names) : void {
		$this->open(true);
		if(is_null($this->prefetch) === false){
			$this->rpc(60,10,pack('Nn',$this->prefetch[1],$this->prefetch[0]).Buffer::bits($this->prefetch[2]),array('60.11'),true);
		}
		if($this->confirming){
			$this->rpc(85,10,Buffer::bits(false),array('85.11'),true);
			$this->published = 0;
		}
		if($this->transactional){
			$this->rpc(90,10,strval(null),array('90.11'),true);
		}
		foreach($this->consumers as $tag => $subscription){
			$queue = $names[$subscription->state['queue']] ?? $subscription->state['queue'];
			$subscription->state['queue'] = $queue;
			$this->rpc(60,20,pack('n',0).Buffer::shortstr($queue).Buffer::shortstr(strval($tag)).Buffer::bits(false,$subscription->state['noAck'],$subscription->state['exclusive'],false).Buffer::table($subscription->state['arguments']),array('60.21'),true);
		}
	}
	public function replay(string $method,array $arguments) : mixed {
		return match($method){
			'exchangeDeclare' => $this->rpc(40,10,pack('n',0).Buffer::shortstr($arguments[0]).Buffer::shortstr($arguments[1]).Buffer::bits(false,$arguments[2],$arguments[3],$arguments[4],false).Buffer::table($arguments[6]),array('40.11'),true),
			'exchangeBind' => $this->rpc(40,30,pack('n',0).Buffer::shortstr($arguments[0]).Buffer::shortstr($arguments[1]).Buffer::shortstr($arguments[2]).Buffer::bits(false).Buffer::table($arguments[3]),array('40.31'),true),
			'queueDeclare' => $this->rpc(50,10,pack('n',0).Buffer::shortstr($arguments[0]).Buffer::bits(false,$arguments[1],$arguments[2],$arguments[3],false).Buffer::table($arguments[5]),array('50.11'),true)->text(),
			'queueBind' => $this->rpc(50,20,pack('n',0).Buffer::shortstr($arguments[0]).Buffer::shortstr($arguments[1]).Buffer::shortstr($arguments[2]).Buffer::bits(false).Buffer::table($arguments[3]),array('50.21'),true)
		};
	}
	public function interrupt(\Throwable $error) : void {
		$this->open = false;
		$this->content = null;
		$this->settle(null,$error);
		$unconfirmed = $this->unconfirmed;
		$this->unconfirmed = array();
		foreach($unconfirmed as $slot){
			$slot->done = true;
			$slot->error = $error;
			$slot->waiter->wakeAll();
		}
	}
	public function shutdown(\Throwable $error,bool $clean = false) : void {
		if($this->closed === false){
			$this->closed = true;
			$this->failure = $clean ? null : $error;
			$this->interrupt($error);
			$this->flow->fail($error);
			$consumers = $this->consumers;
			$this->consumers = array();
			foreach($consumers as $subscription){
				$subscription->close($clean ? null : $error);
			}
			$this->client->release($this);
		}
	}
	public function wake() : void {
		$this->flow->wakeAll();
	}
	public function receive(int $type,string $payload) : void {
		if($type === Buffer::METHOD){
			$buffer = new Buffer($payload);
			$class = $buffer->short();
			$method = $buffer->short();
			$key = $class.chr(46).$method;
			switch($key){
				case '60.60':
					$this->content = array('kind'=>'deliver','consumer'=>$buffer->text(),'tag'=>$buffer->longlong(),'redelivered'=>$buffer->flag(),'exchange'=>$buffer->text(),'key'=>$buffer->text());
					break;
				case '60.50':
					$this->content = array('kind'=>'return','code'=>$buffer->short(),'text'=>$buffer->text(),'exchange'=>$buffer->text(),'key'=>$buffer->text());
					break;
				case '60.71':
					$this->content = array('kind'=>'get','tag'=>$buffer->longlong(),'redelivered'=>$buffer->flag(),'exchange'=>$buffer->text(),'key'=>$buffer->text(),'count'=>$buffer->long());
					break;
				case '60.72':
					$this->settle(false);
					break;
				case '60.80':
				case '60.120':
					$this->confirmed($buffer->longlong(),$buffer->flag(),$key === '60.80');
					break;
				case '60.30':
					$tag = $buffer->text();
					$nowait = $buffer->flag();
					$subscription = $this->consumers[$tag] ?? null;
					unset($this->consumers[$tag]);
					$subscription?->close(new MessagingError('The server cancelled the consumer '.$tag));
					$nowait || $this->client->write(Buffer::method($this->id,60,31,Buffer::shortstr($tag)));
					break;
				case '20.20':
					$this->active = $buffer->flag();
					$this->client->write(Buffer::method($this->id,20,21,Buffer::bits($this->active)));
					$this->active and $this->flow->wakeAll();
					break;
				case '20.40':
					$code = $buffer->short();
					$text = $buffer->text();
					$this->client->write(Buffer::method($this->id,20,41));
					$this->shutdown(new MessagingError('The server closed the channel : '.$text,$code));
					break;
				default:
					$this->settle($buffer,null,$key);
			}
		} else if($type === Buffer::HEADER and is_null($this->content) === false){
			$buffer = new Buffer($payload);
			$buffer->short();
			$buffer->short();
			$this->content['size'] = $buffer->longlong();
			$this->content['properties'] = $buffer->properties();
			$this->content['body'] = strval(null);
			$this->content['size'] === 0 and $this->assembled();
		} else if($type === Buffer::BODY and isset($this->content['size'])){
			$this->content['body'] .= $payload;
			strlen($this->content['body']) >= $this->content['size'] and $this->assembled();
		} else {
			throw new MessagingError('The server sent a frame that is not expected on the channel '.$this->id,0,null,true);
		}
	}
	private function assembled() : void {
		$content = $this->content;
		$this->content = null;
		$properties = $content['properties'];
		$attributes = array('exchange'=>$content['exchange'],'properties'=>array_diff_key($properties,array('headers'=>true)));
		$reply = $properties['replyTo'] ?? null;
		$replier = is_null($reply) ? null : function(string $body,array $headers) use($reply,$properties) : void {
			$this->publish(strval(null),$reply,$body,$headers,array_filter(array('correlationId'=>$properties['correlationId'] ?? null),static fn(? string $value) : bool => is_null($value) === false));
		};
		if($content['kind'] === 'return'){
			$this->returned = array($content['code'],$content['text']);
			$message = new Message($content['key'],$content['body'],$properties['headers'] ?? array(),$reply,null,null,false,$attributes + array('code'=>$content['code'],'reason'=>$content['text']));
			foreach($this->returns as $listener){
				try {
					$listener($message);
				} catch(\Throwable){
				}
			}
			return;
		}
		$subscription = $content['kind'] === 'deliver' ? ($this->consumers[$content['consumer']] ?? null) : null;
		$manual = ($content['kind'] === 'get' or (is_null($subscription) === false and $subscription->state['noAck'] === false));
		$generation = $this->generation;
		$tag = $content['tag'];
		$acker = $manual ? function(string $action) use($generation,$tag) : void {
			if($generation === $this->generation and $this->isOpen()){
				match($action){
					'ack' => $this->ack($tag),
					'nack' => $this->nack($tag,false,true),
					'reject' => $this->reject($tag,false),
					default => null
				};
			}
		} : null;
		$message = new Message($content['key'],$content['body'],$properties['headers'] ?? array(),$reply,null,$tag,$content['redelivered'],$attributes + ($content['kind'] === 'get' ? array('remaining'=>$content['count']) : array('consumer'=>$content['consumer'])),$acker,$replier);
		if($content['kind'] === 'get'){
			$this->settle($message);
		} else {
			$subscription?->push($message);
		}
	}
	private function confirmed(int $tag,bool $multiple,bool $accepted) : void {
		$returned = $this->returned;
		$this->returned = null;
		foreach($this->unconfirmed as $sequence => $slot){
			if($sequence === $tag or ($multiple and $sequence <= $tag)){
				$slot->done = true;
				if($accepted === false){
					$slot->error = new MessagingError('The server did not accept the message');
				} else if($sequence === $tag and is_null($returned) === false){
					$slot->error = new MessagingError('The message was returned by the server : '.$returned[1],$returned[0]);
				}
				$slot->waiter->wakeAll();
			}
		}
	}
	private function settle(mixed $value,? \Throwable $error = null,? string $key = null) : void {
		$pending = $this->pending;
		if(is_null($pending) === false and (is_null($key) or in_array($key,$pending->expect,true))){
			$this->pending = null;
			$pending->done = true;
			$pending->value = $value;
			$pending->error = $error;
			$pending->waiter->wakeAll();
		}
	}
	private function ready(bool $internal = false) : void {
		if($this->closed){
			throw new ClosedError('The channel is closed'.(is_null($this->failure) ? strval(null) : ' : '.$this->failure->getMessage()),0,$this->failure);
		}
		$internal || $this->client->ready();
	}
	private function rpc(int $class,int $method,string $arguments,array $expect,bool $internal = false,bool $opening = false) : mixed {
		$permit = $this->lock->acquire();
		try {
			$this->ready($internal);
			if($this->open === false and $opening === false){
				throw new ClosedError('The channel is not open');
			}
			$pending = new \stdClass();
			$pending->expect = $expect;
			$pending->done = false;
			$pending->value = $pending->error = null;
			$pending->waiter = new Waiters();
			$this->pending = $pending;
			$this->client->write(Buffer::method($this->id,$class,$method,$arguments));
			if($pending->done === false){
				$pending->waiter->wait($this->client->getTimeout());
			}
			if(is_null($pending->error) === false){
				throw $pending->error;
			}
			return $pending->value;
		} finally {
			if(isset($pending) and $this->pending === $pending){
				$this->pending = null;
			}
			$permit->release();
		}
	}
}

?>