<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

final class Result {
	public function __construct(public readonly array $command,public readonly int $code,public readonly ? int $signal,public readonly string $stdout,public readonly string $stderr,public readonly float $duration){
	}
	public function isSuccessful() : bool {
		return $this->code === 0;
	}
	public function getOutput() : string {
		return $this->stdout;
	}
	public function getErrorOutput() : string {
		return $this->stderr;
	}
	public function lines() : array {
		return $this->stdout === strval(null) ? array() : preg_split('/\r?\n/',rtrim($this->stdout,"\r\n"));
	}
	public function json(bool $associative = true) : mixed {
		return json_decode($this->stdout,$associative,512,JSON_THROW_ON_ERROR);
	}
	public function throw() : static {
		if($this->code !== 0){
			$detail = trim($this->stderr) === strval(null) ? strval(null) : ' : '.substr(trim($this->stderr),0,512);
			throw new ProcessError('The process '.basename(strval(current($this->command))).(is_null($this->signal) ? ' exited with the code '.$this->code : ' was terminated by the signal '.$this->signal).$detail,$this->code,null,$this);
		}
		return $this;
	}
}

?>