<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use Swoole\Runtime;

use function Tak\Asyncio\async;

final class Process {
	public const int SIGHUP = 1;
	public const int SIGINT = 2;
	public const int SIGQUIT = 3;
	public const int SIGKILL = 9;
	public const int SIGUSR1 = (PHP_OS_FAMILY === 'Darwin' or PHP_OS_FAMILY === 'BSD') ? 30 : (PHP_OS_FAMILY === 'Solaris' ? 16 : 10);
	public const int SIGUSR2 = (PHP_OS_FAMILY === 'Darwin' or PHP_OS_FAMILY === 'BSD') ? 31 : (PHP_OS_FAMILY === 'Solaris' ? 17 : 12);
	public const int SIGTERM = 15;
	public const int SIGCONT = (PHP_OS_FAMILY === 'Darwin' or PHP_OS_FAMILY === 'BSD') ? 19 : (PHP_OS_FAMILY === 'Solaris' ? 25 : 18);
	public const int SIGSTOP = (PHP_OS_FAMILY === 'Darwin' or PHP_OS_FAMILY === 'BSD') ? 17 : (PHP_OS_FAMILY === 'Solaris' ? 23 : 19);

	private const array LIMITS = array('core'=>'POSIX_RLIMIT_CORE','cpu'=>'POSIX_RLIMIT_CPU','data'=>'POSIX_RLIMIT_DATA','filesize'=>'POSIX_RLIMIT_FSIZE','files'=>'POSIX_RLIMIT_NOFILE','memory'=>'POSIX_RLIMIT_AS','processes'=>'POSIX_RLIMIT_NPROC','stack'=>'POSIX_RLIMIT_STACK');

	private mixed $handle = null;
	private mixed $watch = null;
	private int $pid = 0;
	private ? Stream $stdin = null;
	private ? Stream $stdout = null;
	private ? Stream $stderr = null;
	private ? int $code = null;
	private ? int $signal = null;
	private ? string $watcher = null;
	private ? string $timer = null;
	private ? string $deadline = null;
	private ? string $killer = null;
	private ? string $subscription = null;
	private ? Cancellation $cancellation = null;
	private ? \Throwable $failure = null;
	private Waiters $waiters;
	private float $interval = 0.005;
	private float $started = 0;
	private float $ended = 0;
	private float $timeout = 0;
	private float $grace = 5;
	private bool $tree = false;
	private bool $referenced = true;

	private function __construct(private array $command){
		$this->waiters = new Waiters();
	}
	public static function start(array $command,? string $cwd = null,? array $env = null,bool $inherit = true,mixed $stdin = 'pipe',mixed $stdout = 'pipe',mixed $stderr = 'pipe',bool $merge = false,array $limits = array(),float $timeout = 0,float $grace = 5,bool $tree = false,? Cancellation $cancellation = null,? bool $sockets = null,? bool $files = null,bool $verbatim = false) : self {
		$command = array_map(strval(...),array_values($command));
		if(empty($command) or $command[0] === strval(null)){
			throw new ProcessError('The command is empty');
		}
		foreach($command as $argument){
			if(str_contains($argument,chr(0))){
				throw new ProcessError('The command arguments can not contain NUL bytes');
			}
		}
		$command[0] = self::find($command[0],$cwd) ?? throw new ProcessError('The executable '.$command[0].' was not found');
		if(is_null($cwd) === false and is_dir($cwd) === false){
			throw new ProcessError('The working directory '.$cwd.' does not exist');
		}
		$cancellation?->throwIfCancelled();
		$windows = DIRECTORY_SEPARATOR === chr(92);
		$sockets = ($windows or ($sockets ?? Loop::name() === 'Swoole'));
		$files = ($files ?? $windows);
		$null = $windows ? 'NUL' : '/dev/null';
		$pipe = static fn(string $mode) : array => $sockets ? array('socket') : array('pipe',$mode);
		$spec = array();
		$paths = array();
		foreach(array($stdin,$stdout,$merge ? array('redirect',1) : $stderr) as $index => $target){
			$spec[$index] = match(true){
				($target === 'pipe' and $files and $index > 0) => array('file',$paths[$index] = tempnam(sys_get_temp_dir(),'aio') ?: throw new ProcessError('A temporary file for the output could not be created'),'a'),
				$target === 'pipe' => $pipe($index === 0 ? 'r' : 'w'),
				$target === 'null' , is_null($target) => array('file',$null,$index === 0 ? 'r' : 'w'),
				$target === 'inherit' => match($index){ 0 => STDIN , 1 => STDOUT , default => STDERR },
				is_resource($target) , is_array($target) => $target,
				is_string($target) => array('file',$target,$index === 0 ? 'r' : 'a'),
				default => throw new ProcessError('The descriptor '.$index.' is not valid')
			};
		}
		if($windows === false){
			$spec[3] = $pipe('w');
		}
		if(is_null($env) === false){
			$env = array_map(strval(...),$inherit ? array_merge(getenv(),$env) : $env);
		}
		$process = new self($command);
		$arguments = $command;
		$restore = self::limit($limits,$arguments);
		if($verbatim and $windows){
			$arguments = implode(chr(32),array(chr(34).$command[0].chr(34),...array_slice($command,1)));
		}
		$pipes = array();
		$message = null;
		set_error_handler(static function(int $level,string $text) use(& $message) : bool {
			$message = $text;
			return true;
		});
		try {
			$handle = self::native(static function() use($arguments,$spec,& $pipes,$cwd,$env) : mixed {
				return proc_open($arguments,$spec,$pipes,$cwd,$env,array('bypass_shell'=>true,'suppress_errors'=>true));
			});
		} finally {
			restore_error_handler();
			foreach($restore as $resource => list($soft,$hard)){
				posix_setrlimit($resource,$soft,$hard);
			}
		}
		if(is_resource($handle) === false){
			array_map(unlink(...),$paths);
			throw new ProcessError('The process '.basename($command[0]).' could not be started'.(is_null($message) ? strval(null) : ' : '.$message));
		}
		$status = self::native(static fn() : array => proc_get_status($handle));
		$process->handle = $handle;
		$process->pid = intval($status['pid']);
		$process->started = microtime(true);
		$process->timeout = $timeout;
		$process->grace = $grace;
		$process->tree = $tree;
		$process->stdin = isset($pipes[0]) ? new Stream($pipes[0],false,true) : null;
		$reference = \WeakReference::create($process);
		$alive = static fn() : bool => $reference->get()?->check() === false;
		foreach(array(1=>'stdout',2=>'stderr') as $index => $name){
			$process->$name = match(true){
				isset($pipes[$index]) => new Stream($pipes[$index],true,false),
				isset($paths[$index]) => new Stream(fopen($paths[$index],'r'),true,false,$paths[$index],$alive),
				default => null
			};
		}
		if(isset($pipes[3])){
			$process->watch = $pipes[3];
			stream_set_blocking($pipes[3],false);
			$process->watcher = Loop::onReadable($pipes[3],static function(string $id) use($reference) : void {
				Loop::cancel($id);
				$reference->get()?->exited();
			});
		}
		$process->poll($windows ? 0.05 : 0.25);
		if($timeout > 0){
			$process->deadline = Loop::delay($timeout,static function() use($reference,$timeout) : void {
				$reference->get()?->abort(new TimeoutError('The process did not finish within '.$timeout.' seconds'));
			});
		}
		if(is_null($cancellation) === false){
			$process->cancellation = $cancellation;
			$process->subscription = $cancellation->subscribe(static function(? \Throwable $exception = null) use($reference) : void {
				$reference->get()?->abort($exception ?? new CancelledError('The process was cancelled'));
			});
		}
		return $process;
	}
	public static function shell(string $line,mixed ...$options) : self {
		if(DIRECTORY_SEPARATOR === chr(92)){
			return self::start(array(getenv('COMSPEC') ?: 'cmd.exe','/D','/S','/C',chr(34).$line.chr(34)),...$options + array('verbatim'=>true));
		} else {
			return self::start(array(is_file('/bin/sh') ? '/bin/sh' : 'sh','-c',$line),...$options);
		}
	}
	public static function run(array $command,string | iterable | null $input = null,int $limit = 1 << 26,bool $check = false,mixed ...$options) : Result {
		if(is_null($input)){
			$options['stdin'] ??= 'null';
		} else {
			$options['stdin'] = 'pipe';
		}
		$process = self::start($command,...$options);
		$collect = static function(? Stream $stream) use($process,$limit) : string {
			try {
				return is_null($stream) ? strval(null) : $stream->readAll($limit);
			} catch(ProcessError $error){
				$process->kill();
				throw $error;
			}
		};
		$stdout = async($collect,$process->stdout);
		$stderr = async($collect,$process->stderr);
		$writer = async(static function() use($process,$input) : void {
			try {
				foreach(is_string($input) ? array($input) : ($input ?? array()) as $chunk){
					$process->stdin->write(strval($chunk));
				}
			} catch(ClosedError){
			} finally {
				$process->stdin?->close();
			}
		});
		try {
			$code = $process->wait();
			$result = new Result($command,$code,$process->signal,$stdout->await(),$stderr->await(),$process->ended - $process->started);
			$writer->await();
		} catch(\Throwable $error){
			$process->kill();
			$stdout->ignore();
			$stderr->ignore();
			$writer->ignore();
			throw $error;
		}
		return $check ? $result->throw() : $result;
	}
	public static function find(string $name,? string $cwd = null) : ? string {
		$windows = DIRECTORY_SEPARATOR === chr(92);
		$extensions = $windows ? array_merge(array(strval(null)),explode(chr(59),strtolower(getenv('PATHEXT') ?: '.com;.exe;.bat;.cmd'))) : array(strval(null));
		$usable = static fn(string $path) : bool => is_file($path) and ($windows or is_executable($path));
		if(str_contains($name,chr(47)) or str_contains($name,DIRECTORY_SEPARATOR)){
			$absolute = (str_starts_with($name,chr(47)) or preg_match('/^[a-z]:/i',$name) === 1);
			$base = ($absolute or is_null($cwd)) ? $name : rtrim($cwd,'/\\').DIRECTORY_SEPARATOR.$name;
			foreach($extensions as $extension){
				if($usable($base.$extension)){
					return $name.$extension;
				}
			}
			return null;
		}
		foreach(explode(PATH_SEPARATOR,getenv('PATH') ?: '/usr/local/bin:/usr/bin:/bin') as $directory){
			foreach($extensions as $extension){
				$path = rtrim($directory === strval(null) ? chr(46) : $directory,'/\\').DIRECTORY_SEPARATOR.$name.$extension;
				if($usable($path)){
					return $path;
				}
			}
		}
		return null;
	}
	public static function capabilities() : array {
		$windows = DIRECTORY_SEPARATOR === chr(92);
		return array(
			'pipes'=>$windows === false and Loop::name() !== 'Swoole',
			'sockets'=>true,
			'signals'=>$windows === false,
			'limits'=>function_exists('posix_setrlimit'),
			'tree'=>is_readable('/proc/self/stat'),
			'groups'=>false,
			'pty'=>false
		);
	}
	public static function descendants(int $pid) : array {
		$children = array();
		foreach(glob('/proc/[0-9]*/stat',GLOB_NOSORT) ?: array() as $file){
			$stat = @file_get_contents($file);
			if(is_string($stat) and ($offset = strrpos($stat,chr(41))) !== false){
				$fields = explode(chr(32),trim(substr($stat,$offset + 1)));
				$children[intval($fields[1] ?? 0)] []= intval(basename(dirname($file)));
			}
		}
		$found = array();
		$queue = array($pid);
		while(is_null($parent = array_shift($queue)) === false){
			foreach($children[$parent] ?? array() as $child){
				if(in_array($child,$found,true) === false){
					$found []= $child;
					$queue []= $child;
				}
			}
		}
		return $found;
	}
	public function reference(bool $referenced = true) : static {
		$this->referenced = $referenced;
		foreach(array($this->watcher,$this->timer) as $id){
			if(is_null($id) === false){
				$referenced ? Loop::reference($id) : Loop::unreference($id);
			}
		}
		return $this;
	}
	public function unreference() : static {
		return $this->reference(false);
	}
	public function getPid() : int {
		return $this->pid;
	}
	public function getCommand() : array {
		return $this->command;
	}
	public function getStdin() : ? Stream {
		return $this->stdin;
	}
	public function getStdout() : ? Stream {
		return $this->stdout;
	}
	public function getStderr() : ? Stream {
		return $this->stderr;
	}
	public function isRunning() : bool {
		return $this->check() === false;
	}
	public function getExitCode() : ? int {
		return $this->code;
	}
	public function getSignal() : ? int {
		return $this->signal;
	}
	public function getDuration() : float {
		return ($this->ended > 0 ? $this->ended : microtime(true)) - $this->started;
	}
	public function wait(float $timeout = 0,? Cancellation $cancellation = null) : int {
		if($this->check() === false){
			$this->waiters->wait($timeout > 0 ? $timeout : -1,$cancellation);
		}
		if(is_null($this->failure) === false){
			throw $this->failure;
		}
		return $this->code;
	}
	public function signal(int $signal,bool $tree = false) : bool {
		if($this->check()){
			return false;
		}
		$descendants = ($tree and is_readable('/proc/self/stat')) ? self::descendants($this->pid) : array();
		$handle = $this->handle;
		$sent = self::native(static fn() : bool => @proc_terminate($handle,$signal));
		if(function_exists('posix_kill')){
			foreach($descendants as $pid){
				@posix_kill($pid,$signal);
			}
		}
		return $sent;
	}
	public function terminate(float $grace = 5,bool $tree = false) : int {
		$this->stop($grace,$tree);
		if($this->check() === false){
			$this->waiters->wait(-1,null,null,false);
		}
		return $this->code;
	}
	public function kill(bool $tree = false) : void {
		$this->signal(self::SIGKILL,$tree);
	}
	public function getStats() : array {
		return array(
			'pid'=>$this->pid,
			'running'=>$this->check() === false,
			'code'=>$this->code,
			'signal'=>$this->signal,
			'duration'=>$this->getDuration(),
			'stdin'=>$this->stdin?->getStats()['sent'] ?? 0,
			'stdout'=>$this->stdout?->getStats()['received'] ?? 0,
			'stderr'=>$this->stderr?->getStats()['received'] ?? 0
		);
	}
	private function stop(float $grace,bool $tree) : void {
		if($this->check()){
			return;
		}
		if($grace <= 0 or DIRECTORY_SEPARATOR === chr(92)){
			$this->signal(self::SIGKILL,$tree);
		} else {
			$this->signal(self::SIGTERM,$tree);
			if(is_null($this->killer)){
				$reference = \WeakReference::create($this);
				$this->killer = Loop::delay($grace,static function() use($reference,$tree) : void {
					$reference->get()?->signal(self::SIGKILL,$tree);
				});
			}
		}
	}
	private function abort(\Throwable $failure) : void {
		if($this->check() === false){
			$this->failure ??= $failure;
			$this->stop($this->grace,$this->tree);
		}
	}
	private function exited() : void {
		$this->watcher = null;
		if($this->check() === false){
			is_null($this->timer) || Loop::cancel($this->timer);
			$this->interval = 0.001;
			$this->poll(0.25);
		}
	}
	private function poll(float $limit) : void {
		$reference = \WeakReference::create($this);
		$this->timer = Loop::delay($this->interval,static function() use($reference,$limit) : void {
			$process = $reference->get();
			if(is_null($process) === false){
				$process->timer = null;
				if($process->check() === false){
					$process->interval = min($limit,$process->interval * 1.5);
					$process->poll($limit);
				}
			}
		});
		$this->referenced || Loop::unreference($this->timer);
	}
	private function check() : bool {
		if(is_null($this->code) === false or is_resource($this->handle) === false){
			return true;
		}
		$handle = $this->handle;
		$status = self::native(static fn() : array => proc_get_status($handle));
		if($status['running']){
			return false;
		}
		$this->signal = $status['signaled'] ? intval($status['termsig']) : null;
		$this->code = is_null($this->signal) ? intval($status['exitcode']) : 128 + $this->signal;
		$this->ended = microtime(true);
		$this->release();
		$this->waiters->wakeAll();
		return true;
	}
	private function release() : void {
		foreach(array('watcher','timer','deadline','killer') as $name){
			if(is_null($this->$name) === false){
				Loop::cancel($this->$name);
				$this->$name = null;
			}
		}
		if(is_null($this->subscription) === false){
			$this->cancellation->unsubscribe($this->subscription);
			$this->subscription = $this->cancellation = null;
		}
		if(is_resource($this->watch)){
			@fclose($this->watch);
		}
		$this->stdin?->close();
	}
	private static function limit(array $limits,array & $command) : array {
		$restore = array();
		if(empty($limits)){
			return $restore;
		}
		if(function_exists('posix_setrlimit') === false){
			throw new ProcessError('Resource limits need the posix extension');
		}
		$shell = file_exists('/bin/sh') ? '/bin/sh' : 'sh';
		foreach($limits as $name => $value){
			$resource = defined(self::LIMITS[$name] ?? 'POSIX_RLIMIT_UNKNOWN') ? constant(self::LIMITS[$name]) : throw new ProcessError('The resource limit '.$name.' is not supported here');
			list($soft,$hard) = array_values(posix_getrlimit($resource));
			$soft = is_int($soft) ? $soft : POSIX_RLIMIT_INFINITY;
			$hard = is_int($hard) ? $hard : POSIX_RLIMIT_INFINITY;
			$wanted = ($hard === POSIX_RLIMIT_INFINITY or $hard < 0) ? intval($value) : min(intval($value),$hard);
			if($name === 'cpu'){
				$command = array($shell,'-c','ulimit -S -t '.($wanted < 0 ? 'unlimited' : $wanted).' && exec "$@"','sh',...$command);
			} else if(posix_setrlimit($resource,$wanted,$hard) === false){
				foreach($restore as $previous => list($before,$maximum)){
					posix_setrlimit($previous,$before,$maximum);
				}
				throw new ProcessError('The resource limit '.$name.' could not be applied : '.posix_strerror(posix_get_last_error()));
			} else {
				$restore[$resource] = array($soft,$hard);
			}
		}
		return $restore;
	}
	private static function native(\Closure $call) : mixed {
		$hooks = Loop::name() === 'Swoole' ? Runtime::getHookFlags() : 0;
		if($hooks === 0){
			return $call();
		}
		try {
			Runtime::setHookFlags(0);
			return $call();
		} finally {
			Runtime::setHookFlags($hooks);
		}
	}
	public function __destruct(){
		if(is_resource($this->handle) and $this->check() === false){
			$this->signal(self::SIGKILL,$this->tree);
			$this->release();
		}
		$this->stdout?->close();
		$this->stderr?->close();
		$handle = $this->handle;
		$this->handle = null;
		if(is_resource($handle)){
			self::native(static fn() : int => proc_close($handle));
		}
	}
}

?>