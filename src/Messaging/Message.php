<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

final class Message {
	private bool $settled = false;

	public function __construct(public readonly string $topic,public readonly string $body,public readonly array $headers = array(),public readonly ? string $replyTo = null,public readonly ? string $key = null,public readonly int | string | null $id = null,public readonly bool $redelivered = false,public readonly array $attributes = array(),private ? \Closure $acker = null,private ? \Closure $replier = null){
	}
	public function header(string $name,mixed $default = null) : mixed {
		foreach($this->headers as $key => $value){
			if(strcasecmp(strval($key),$name) === 0){
				return is_array($value) ? (current($value) === false ? $default : current($value)) : $value;
			}
		}
		return $default;
	}
	public function attribute(string $name,mixed $default = null) : mixed {
		return $this->attributes[$name] ?? $default;
	}
	public function json(bool $associative = true) : mixed {
		return json_decode($this->body,$associative,512,JSON_THROW_ON_ERROR);
	}
	public function ack() : void {
		$this->settle('ack');
	}
	public function nack(bool $requeue = true) : void {
		$this->settle($requeue ? 'nack' : 'reject');
	}
	public function reject() : void {
		$this->settle('reject');
	}
	public function progress() : void {
		is_null($this->acker) || ($this->acker)('progress',$this);
	}
	public function reply(string $body,array $headers = array()) : void {
		if(is_null($this->replier)){
			throw new MessagingError('The message '.$this->topic.' does not expect a reply');
		}
		($this->replier)($body,$headers,$this);
	}
	public function needsAck() : bool {
		return is_null($this->acker) === false and $this->settled === false;
	}
	public function isSettled() : bool {
		return $this->settled;
	}
	private function settle(string $action) : void {
		if($this->settled === false){
			$this->settled = true;
			is_null($this->acker) || ($this->acker)($action,$this);
		}
	}
}

?>