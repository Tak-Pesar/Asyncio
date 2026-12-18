<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Messaging\Subscription;

use Tak\Asyncio\Messaging\MessagingError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

final class JetStream {
	public function __construct(private Nats $nats,private string $prefix = '$JS.API',private float $timeout = 5){
	}
	public function api(string $subject,array | string | null $payload = null,float $timeout = 0) : array {
		$body = is_array($payload) ? json_encode((object) $payload,JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) : strval($payload);
		try {
			$response = $this->nats->request($this->prefix.chr(46).$subject,$body,array(),$timeout > 0 ? $timeout : $this->timeout);
		} catch(MessagingError $error){
			throw $error->getCode() === 503 ? new MessagingError('JetStream is not enabled on the server',503,$error) : $error;
		}
		$data = json_decode($response->body,true);
		if(is_array($data) === false){
			throw new MessagingError('JetStream sent an answer that can not be read');
		}
		if(isset($data['error'])){
			throw new MessagingError(strval($data['error']['description'] ?? 'JetStream error'),intval($data['error']['err_code'] ?? $data['error']['code'] ?? 0));
		}
		return $data;
	}
	public function info() : array {
		return $this->api('INFO');
	}
	public function createStream(string $name,array $subjects = array(),array $config = array()) : array {
		return $this->api('STREAM.CREATE.'.self::name($name),array('name'=>$name,'subjects'=>array_values($subjects ?: array($name))) + $config);
	}
	public function updateStream(string $name,array $config) : array {
		return $this->api('STREAM.UPDATE.'.self::name($name),array('name'=>$name) + $config);
	}
	public function streamInfo(string $name) : array {
		return $this->api('STREAM.INFO.'.self::name($name));
	}
	public function streams() : array {
		return $this->api('STREAM.NAMES')['streams'] ?? array();
	}
	public function purgeStream(string $name,array $filter = array()) : int {
		return intval($this->api('STREAM.PURGE.'.self::name($name),$filter ?: null)['purged'] ?? 0);
	}
	public function deleteStream(string $name) : bool {
		return boolval($this->api('STREAM.DELETE.'.self::name($name))['success'] ?? false);
	}
	public function publish(string $subject,string $body,array $headers = array(),? string $id = null,? string $expectedStream = null,? int $expectedSequence = null,float $timeout = 0) : array {
		$headers += array_filter(array('Nats-Msg-Id'=>$id,'Nats-Expected-Stream'=>$expectedStream,'Nats-Expected-Last-Sequence'=>is_null($expectedSequence) ? null : strval($expectedSequence)),static fn(? string $value) : bool => is_null($value) === false);
		try {
			$response = $this->nats->request($subject,$body,$headers,$timeout > 0 ? $timeout : $this->timeout);
		} catch(MessagingError $error){
			throw $error->getCode() === 503 ? new MessagingError('No stream listens on the subject '.$subject,503,$error) : $error;
		}
		$data = json_decode($response->body,true);
		if(is_array($data) === false or isset($data['error'])){
			throw new MessagingError(strval($data['error']['description'] ?? 'The stream did not acknowledge the message'),intval($data['error']['err_code'] ?? 0));
		}
		return array('stream'=>strval($data['stream'] ?? null),'sequence'=>intval($data['seq'] ?? 0),'duplicate'=>boolval($data['duplicate'] ?? false));
	}
	public function createConsumer(string $stream,string $name,array $config = array()) : array {
		$config += array('durable_name'=>$name,'name'=>$name,'ack_policy'=>'explicit');
		return $this->api('CONSUMER.CREATE.'.self::name($stream).chr(46).self::name($name),array('stream_name'=>$stream,'config'=>$config));
	}
	public function consumerInfo(string $stream,string $name) : array {
		return $this->api('CONSUMER.INFO.'.self::name($stream).chr(46).self::name($name));
	}
	public function deleteConsumer(string $stream,string $name) : bool {
		return boolval($this->api('CONSUMER.DELETE.'.self::name($stream).chr(46).self::name($name))['success'] ?? false);
	}
	public function getMessage(string $stream,int $sequence = 0,? string $lastBySubject = null) : ? Message {
		try {
			$data = $this->api('STREAM.MSG.GET.'.self::name($stream),is_null($lastBySubject) ? array('seq'=>$sequence) : array('last_by_subj'=>$lastBySubject));
		} catch(MessagingError $error){
			if($error->getCode() === 10037){
				return null;
			}
			throw $error;
		}
		$message = $data['message'] ?? array();
		$attributes = array('stream'=>$stream,'sequence'=>intval($message['seq'] ?? 0),'time'=>$message['time'] ?? null);
		$headers = isset($message['hdrs']) ? Nats::decodeHeaders(strval(base64_decode($message['hdrs'])),$attributes) : array();
		return new Message(strval($message['subject'] ?? null),strval(base64_decode($message['data'] ?? strval(null))),$headers,null,null,intval($message['seq'] ?? 0),false,$attributes);
	}
	public function fetch(string $stream,string $consumer,int $batch = 1,float $timeout = 5,bool $noWait = false) : array {
		$inbox = $this->nats->inbox();
		$subscription = $this->nats->subscribe($inbox,null,null,max(16,$batch * 2));
		$messages = array();
		try {
			$request = array('batch'=>$batch) + ($noWait ? array('no_wait'=>true) : array('expires'=>intval(max(0.05,$timeout) * 1000000000)));
			$this->nats->publish($this->prefix.'.CONSUMER.MSG.NEXT.'.self::name($stream).chr(46).self::name($consumer),json_encode($request),array(),$inbox);
			$deadline = microtime(true) + $timeout + 0.5;
			while(count($messages) < $batch and ($remaining = $deadline - microtime(true)) > 0){
				try {
					$incoming = $subscription->receive($remaining);
				} catch(TimeoutError){
					break;
				}
				if(is_null($incoming)){
					break;
				}
				$status = $incoming->attribute('status');
				if($status === 100){
					continue;
				} else if(is_null($status) === false){
					if(in_array($status,array(404,408),true) or count($messages) > 0){
						break;
					}
					throw new MessagingError('The consumer refused the request : '.$incoming->attribute('description'),$status);
				}
				$messages []= $this->wrap($incoming,$stream,$consumer);
			}
		} finally {
			$subscription->cancel();
		}
		return $messages;
	}
	public function consume(string $stream,string $consumer,? callable $handler = null,int $batch = 32,float $expires = 5,int $capacity = 256) : Subscription {
		$subscription = new Subscription($stream.chr(46).$consumer,$capacity);
		async(function() use($subscription,$stream,$consumer,$batch,$expires) : void {
			$failures = 0;
			while($subscription->isActive() and $this->nats->isClosed() === false){
				try {
					foreach($this->fetch($stream,$consumer,$batch,$expires) as $message){
						$subscription->push($message);
					}
					$failures = 0;
				} catch(\Throwable $error){
					if($this->nats->isClosed() or ++$failures > 60){
						$subscription->close($this->nats->isClosed() ? null : $error);
						break;
					}
					\Tak\Asyncio\delay(min(5,0.1 * $failures));
				}
			}
			$subscription->close();
		})->ignore();
		is_null($handler) || $subscription->consume($handler);
		return $subscription;
	}
	private function wrap(Message $incoming,string $stream,string $consumer) : Message {
		$reply = strval($incoming->replyTo);
		$parts = explode(chr(46),$reply);
		$attributes = array('stream'=>$stream,'consumer'=>$consumer);
		if(count($parts) >= 9 and $parts[0] === '$JS' and $parts[1] === 'ACK'){
			$offset = count($parts) >= 11 ? 4 : 2;
			$attributes = array('stream'=>$parts[$offset],'consumer'=>$parts[$offset + 1],'delivered'=>intval($parts[$offset + 2]),'sequence'=>intval($parts[$offset + 3]),'consumerSequence'=>intval($parts[$offset + 4]),'timestamp'=>intval($parts[$offset + 5]),'pending'=>intval($parts[$offset + 6]));
		}
		$acker = function(string $action) use($reply) : void {
			$reply === strval(null) || $this->nats->publish($reply,match($action){ 'ack' => '+ACK' , 'nack' => '-NAK' , 'reject' => '+TERM' , default => '+WPI' });
		};
		return new Message($incoming->topic,$incoming->body,$incoming->headers,$reply === strval(null) ? null : $reply,null,$attributes['sequence'] ?? null,($attributes['delivered'] ?? 1) > 1,$attributes,$acker);
	}
	private static function name(string $name) : string {
		if($name === strval(null) or preg_match('/[\s.*>\/\\\\\x00-\x1f]/',$name) === 1){
			throw new MessagingError('The name '.json_encode($name).' is not valid');
		}
		return $name;
	}
}

?>