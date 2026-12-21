# **************************************************************************
# *
# * Authors:     J.M. de la Rosa Trevin (delarosatrevin@gmail.com)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# * This program is distributed in the hope that it will be useful,
# * but WITHOUT ANY WARRANTY; without even the implied warranty of
# * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# * GNU General Public License for more details.
# *
# **************************************************************************

import sys
import os
import json
import shutil
import socket
import getpass
import argparse
import runpy
import subprocess

from emtools.utils import Color, Path

from emwrap.base import ProcessingConfig
from emwrap.base.config import CONFIG_FILE_NAME
from emwrap.base import config_cli


# Fixed location of the emhub instance used by 'emh --run'.
INSTANCE_DIR = os.path.expanduser('~/.emhub/instances/tomo')

# Source checkouts updated by 'emh --update', found under EMSTACK_HOME.
SOURCE_REPOS = ('emtools', 'emhub', 'emwrap')

# User automatically logged in when running 'emh --run', via emhub's
# EMHUB_LOGGED_USER environment variable (see emhub/emhub/__init__.py,
# '_login_user_from_env'). This is the special admin user created by
# emhub's DataManager.create_admin().
RUN_LOGGED_USER = 'admin'


class EMhubTomo:
    """ Entry point for the 'emh' command. """

    @classmethod
    def _run_config(cls, action):
        """ Run one of the config actions:
            'list'          -> print the current (merged) configuration
            'list:builtin'  -> print the built-in layer
            'list:site'     -> print the site layer (variables expanded)
            'check'         -> validate the current configuration
            'form:JOB_TYPE' -> print the form for the given job type
            'export:FILE'   -> write the inline EMWRAP_CONFIG JSON to FILE
            'test-queue:NAME[:GPUS][:submit]' -> dry run of a queue (job
                               script and submit command of a test job,
                               bash -n); with 'submit', submit the test job
            'queue-tests[:NAME]' -> the queue test runs and their status
            'delete-queue-tests[:NAME]' -> delete them
        """
        if action == 'list':
            config_cli.print_config()

        elif action in ('list:builtin', 'list:site'):
            layer = (ProcessingConfig.get_builtin_config() if action == 'list:builtin'
                     else ProcessingConfig.get_site_config())
            print(json.dumps(layer, indent=4))

        elif action.startswith('export:'):
            path = action.split(':', 1)[1]
            if not path:
                raise Exception("Missing FILE in '--config export:FILE'.")
            path = ProcessingConfig.export_inline_config(path)
            print(f"Site config written to: {Color.bold(path)}")
            print(f"Use it with: export EMWRAP_CONFIG={path}")

        elif action == 'check':
            config_cli.check_config()
            print(Color.green("Configuration is valid."))

        elif action.startswith('test-queue:'):
            parts = action.split(':')[1:]
            submit = bool(parts) and parts[-1] == 'submit'
            if submit:
                parts = parts[:-1]
            name, gpus = (parts + ['', ''])[:2]
            if not name:
                raise Exception("Missing NAME in '--config test-queue:NAME'.")
            config_cli.test_queue(name, gpus=int(gpus or 0), submit=submit)
            print(Color.green("Test job OK." if submit else
                              "Dry run OK: nothing was submitted."))

        elif action.split(':')[0] in ('queue-tests', 'delete-queue-tests'):
            config_cli.queue_tests(action.partition(':')[2] or None,
                                   delete=action.startswith('delete-'))

        elif action.startswith('form:'):
            jobtype = action.split(':', 1)[1]
            if not jobtype:
                raise Exception("Missing JOB_TYPE in '--config form:JOB_TYPE'.")
            if ProcessingConfig.get_job_conf(jobtype) is None:
                raise Exception(
                    f"Job type: {jobtype} is not a known emwrap job type "
                    "(see ProcessingConfig.get_jobs()).")
            formFile = ProcessingConfig.get_job_form_file(jobtype)
            if not os.path.exists(formFile):
                raise Exception(f"Form file: {Color.red(formFile)} does not exists.")
            form = ProcessingConfig.get_job_form(jobtype)
            print(json.dumps(form, indent=4))

        else:
            raise Exception(
                f"Invalid --config value: '{action}'. "
                "Expected one of: 'list', 'list:builtin', 'list:site', "
                "'check', 'form:JOB_TYPE', 'export:FILE', "
                "'test-queue:NAME[:GPUS][:submit]', 'queue-tests[:NAME]', "
                "'delete-queue-tests[:NAME]'.")

    @classmethod
    def _copy_missing_templates(cls, templates_dir, target_dir, executable=False,
                                skip=None):
        """ Copy every '*.template' file found directly under 'templates_dir'
        into 'target_dir', stripping the '.template' suffix. Existing files
        in 'target_dir' are never overwritten (their content is left alone).
        When 'executable' is True, every '.sh' file among them (once the
        '.template' suffix is stripped) also has its permissions (re-)set to
        755 on every call -- some shipped .template files are not
        executable in the repo (e.g. depending on how they were checked
        out), and this makes sure the scripts generated from them can always
        be run directly, even on a re-run of 'emh --update'.

        Prints one line per template: copied ones in green, skipped
        (already existing) ones in red. 'skip' is a dict with the names
        (without '.template') not to copy and the reason, printed instead.
        Returns the list of template file names found.
        """
        skip = skip or {}
        template_files = sorted(
            f for f in os.listdir(templates_dir) if f.endswith('.template'))

        for template_file in template_files:
            name = template_file[:-len('.template')]
            src_file = os.path.join(templates_dir, template_file)
            dst_file = os.path.join(target_dir, name)

            if name in skip and not os.path.exists(dst_file):
                print(f"    {Color.red('SKIPPED')}          {name}: {skip[name]}")
                continue
            elif os.path.exists(dst_file):
                print(f"    {Color.red('EXISTS, skipped')}  {name}")
            else:
                shutil.copy2(src_file, dst_file)
                print(f"    {Color.green('COPIED')}           {name}")

            if executable and name.endswith('.sh'):
                os.chmod(dst_file, 0o755)

        return template_files

    @classmethod
    def _get_home_dir(cls):
        """ Return the installation folder, the one holding the 'emh'
        script together with 'bashrc', 'emwrap.bashrc' and 'scripts'.

        The generated 'emh' script exports EMH_HOME with its own location
        (EMHUB_TOMO_HOME in the 'emh-tomo' script of older installations).
        Installations generated before those variables existed are resolved
        from EMSTACK_HOME ('<installation folder>/source'), which 'bashrc'
        exports in all cases.
        """
        for var in ('EMH_HOME', 'EMHUB_TOMO_HOME'):
            if home_dir := os.environ.get(var):
                return os.path.abspath(home_dir)

        emstack_home = os.environ.get('EMSTACK_HOME')
        if not emstack_home:
            raise Exception(
                "Neither EMH_HOME nor EMSTACK_HOME is set, so the "
                "installation folder can not be resolved. Run the 'emh' "
                "script generated by the installer, which activates the "
                "environment before calling this module.")

        return os.path.dirname(os.path.abspath(emstack_home))

    @classmethod
    def _link_emh_script(cls, home_dir):
        """ Older installations have an 'emh-tomo' script, the former name
        of 'emh': add an 'emh' link to it, so both names work (site configs
        and services may still use 'emh-tomo'). """
        emh = os.path.join(home_dir, 'emh')
        old = os.path.join(home_dir, 'emh-tomo')
        if os.path.exists(old) and not os.path.lexists(emh):
            os.symlink('emh-tomo', emh)
            print(f"    {Color.green('CREATED')}          emh -> emh-tomo "
                  f"(new name of the command)")

    @classmethod
    def _complete_site_config(cls, site_file, template_file):
        """ Programs and queues belong to the site config (jobs and packages
        are built in): add to an existing site file what it is missing from
        the template -- the programs it does not define (e.g. new ones of a
        release) and the queues when it has none. Nothing it already has is
        changed. A file that does not parse is left alone. """
        try:
            with open(site_file) as f:
                site = json.load(f)
            with open(template_file) as f:
                template = json.load(f)
        except Exception as e:
            print(f"    {Color.red('NOT CHECKED')}      {CONFIG_FILE_NAME}: {e}")
            return

        added = []
        programs = site.get('programs')
        if not isinstance(programs, dict):
            programs = site['programs'] = {}
        for name, conf in (template.get('programs') or {}).items():
            if name not in programs:
                programs[name] = conf
                added.append(f'program {name}')
        if 'queues' not in site and template.get('queues'):
            site['queues'] = template['queues']
            added.append('queues')

        if added:
            Path.writeJsonAtomic(site_file, site)
            print(f"    {Color.green('ADDED')}            {CONFIG_FILE_NAME}: "
                  f"{', '.join(added)}")

    @classmethod
    def _update_config(cls):
        """ Set up the local configuration files and 'scripts' folder from
        the templates shipped with the code -- existing files are never
        overwritten:
          - copy 'emwrap.bashrc' and the site config 'emwrap_config.json'
            into the installation folder (not the site config while
            EMWRAP_CONFIG is an inline JSON, see below); an existing site
            config gets the programs it does not define and the queues
            when it has none (see _complete_site_config)
          - create its 'forms' and 'workflows' folders (site forms and
            workflows) and its 'scripts' folder, copying into it any
            missing script template

        Everything goes next to the 'emh' script, not into the current
        directory: 'emh' sources 'emwrap.bashrc' from its own folder,
        and 'emwrap.bashrc' in turn resolves the launchers from the
        'scripts' folder next to it.

        Prints one line per template: copied ones in green, skipped
        (already existing) ones in red.
        """
        config_dir = ProcessingConfig.get_config_dir()
        if not os.path.isdir(config_dir):
            raise Exception(f"Config directory not found: {config_dir}")

        home_dir = cls._get_home_dir()
        if not os.path.isdir(home_dir):
            raise Exception(f"Installation folder not found: {home_dir}")

        print(f">>> Updating configuration files in: {Color.bold(home_dir)}")
        cls._link_emh_script(home_dir)
        # An installation still using the inline JSON (deprecated) in its
        # emwrap.bashrc would not use the site config template: it is not
        # copied, so the inline JSON can be exported there instead
        site_file = os.path.join(home_dir, CONFIG_FILE_NAME)
        site_existed = os.path.exists(site_file)
        skip = {}
        if ProcessingConfig.is_inline_config():
            skip[CONFIG_FILE_NAME] = "EMWRAP_CONFIG is an inline JSON (deprecated)"
        config_templates = cls._copy_missing_templates(config_dir, home_dir,
                                                       skip=skip)
        if not config_templates:
            print(Color.red(f"    No config templates found in {config_dir}"))
        if skip and not os.path.exists(site_file):
            print(f"\n    To move it to a site config file:\n"
                  f"      emh --config export:{site_file}\n"
                  f"    and replace the EMWRAP_CONFIG JSON in emwrap.bashrc with:\n"
                  f"      export EMWRAP_CONFIG=$ROOT/{CONFIG_FILE_NAME}\n")

        site_dir = ProcessingConfig.get_site_dir()
        other_site = bool(site_dir) and (os.path.realpath(site_dir) !=
                                         os.path.realpath(home_dir))
        if other_site:
            print(f"    Site config folder (EMWRAP_CONFIG): {Color.bold(site_dir)}, "
                  f"not the installation folder; its folders are not changed.")
        elif site_existed and not skip:
            cls._complete_site_config(
                site_file, os.path.join(config_dir, f'{CONFIG_FILE_NAME}.template'))
        for name in ('forms', 'workflows'):
            folder = os.path.join(home_dir, name)
            if not os.path.isdir(folder):
                os.makedirs(folder)
                print(f"    {Color.green('CREATED')}          {name} folder")

        templates_dir = ProcessingConfig.get_scripts_templates_dir()
        if not os.path.isdir(templates_dir):
            raise Exception(
                f"Scripts templates directory not found: {templates_dir}")

        target_dir = os.path.join(home_dir, 'scripts')
        created_dir = not os.path.isdir(target_dir)
        if created_dir:
            os.makedirs(target_dir)

        print(f">>> Updating scripts in: {Color.bold(target_dir)}")
        print(f"    {Color.green('CREATED')} scripts folder" if created_dir
              else "    scripts folder already exists")

        script_templates = cls._copy_missing_templates(
            templates_dir, target_dir, executable=True)
        if not script_templates:
            print(Color.red(f"    No script templates found in {templates_dir}"))

    @classmethod
    def _update_source(cls):
        """ Update (git pull --prune) each of the emtools/emhub/emwrap
        source checkouts found under EMSTACK_HOME (exported by the
        generated 'bashrc' activation script). This replaces the old
        standalone 'update.sh' script.
        """
        emstack_home = os.environ.get('EMSTACK_HOME')
        if not emstack_home:
            raise Exception(
                "EMSTACK_HOME is not set. Make sure the installation "
                "environment has been activated (e.g. 'source bashrc') "
                "before running 'emh --update'.")

        for repo in SOURCE_REPOS:
            repo_dir = os.path.join(emstack_home, repo)
            print(f">>> Updating {Color.green(repo)}...")
            if not os.path.isdir(repo_dir):
                print(f"    {Color.red('NOT FOUND, skipped')}  {repo_dir}")
                continue
            subprocess.run(['git', 'pull', '--prune'], cwd=repo_dir, check=True)

        print(Color.green("\nAll updates completed successfully!"))

    @classmethod
    def _run_update(cls):
        """ Run the '--update' action: pull the latest changes for the
        emtools/emhub/emwrap source checkouts (previously done by the
        standalone 'update.sh' script), then set up/refresh the local
        configuration files and 'scripts' folder from the (now up to date)
        shipped templates (previously done via '--config update'). Source
        is updated first so that any newly added/changed script templates
        are already in place before they are copied into the 'scripts' folder.

        The configuration step runs in a new Python process, so it uses the
        code just pulled instead of the (possibly outdated) one already
        loaded by this process.
        """
        cls._update_source()
        subprocess.run([sys.executable, '-m', 'emwrap.tomo', '--update-config'],
                       check=True)

    @classmethod
    def _copy_processing_extras(cls, instance_dir):
        """ Copy the processing 'extra' files shipped with emhub (templates
        and blueprint code used by the tomography UI) into a freshly
        created instance. Requires EMSTACK_HOME to be set, which points to
        the folder containing the emtools/emhub/emwrap checkouts (exported
        by the generated 'bashrc' activation script).
        """
        emstack_home = os.environ.get('EMSTACK_HOME')
        if not emstack_home:
            raise Exception(
                "EMSTACK_HOME is not set. Make sure the installation "
                "environment has been activated (e.g. 'source bashrc') "
                "before running 'emh --run'.")

        extras_src = os.path.join(emstack_home, 'emhub', 'extras', 'processing')
        if not os.path.isdir(extras_src):
            raise Exception(f"Processing extras not found: {extras_src}")

        extras_dst = os.path.join(instance_dir, 'extra')
        print(f">>> Copying processing extras into: {Color.bold(extras_dst)}")
        shutil.copytree(extras_src, extras_dst, dirs_exist_ok=True)

    @classmethod
    def _resolve_port(cls, port=None):
        """Return PORT when given, otherwise pick a free TCP port."""
        if port is None:
            return cls._find_free_port()
        if not 1 <= port <= 65535:
            raise Exception(
                f"Invalid port: {port}. Expected a value between 1 and 65535.")
        return port

    @classmethod
    def _find_free_port(cls):
        """ Return a free TCP port in the user/ephemeral range.

        Binds a throwaway socket to port 0 and reads back the port the OS
        assigned to it -- the standard, portable way to get an unused port
        without hardcoding or scanning a range. There is a small race
        between closing this socket and Flask binding the same port, but
        that is an accepted limitation of this approach.
        """
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('', 0))
            return s.getsockname()[1]

    @classmethod
    def _print_port_banner(cls, port):
        """ Print a very visible banner announcing the port the server is
        about to use, including a ready-to-use ssh tunnel command for
        connecting from a client machine when this is run on a remote or
        HPC host.
        """
        host = socket.gethostname()
        user = getpass.getuser()
        sep = Color.bold('=' * 70)
        ssh_tunnel_cmd = f"ssh -NL {port}:localhost:{port} {user}@{host}"
        http_url = f"http://localhost:{port}"
        lines = [
            '',
            sep,
            f"  {Color.bold('emh')} server starting on port: {Color.green(port)}",
            f"  Auto-logged in as user: {RUN_LOGGED_USER}",
            '',
            "  Running on a remote/HPC host? Tunnel from your client with:",
            f"      {Color.green(ssh_tunnel_cmd)}",
            '',
            f"  Then open: {Color.cyan(http_url)}",
            sep,
            '',
        ]
        print('\n'.join(lines))

    @classmethod
    def _launch(cls, launch_args):
        """Launch an emwrap job module (replaces scripts/emwrap_launcher.sh).

        Usage: emh --launch MODULE [-i JOB.STAR] [-o OUTPUT_DIR] ...
        """
        if not launch_args:
            raise Exception(
                "Missing module name after '--launch'. "
                "Usage: emh --launch MODULE [-i JOB.STAR] [-o OUTPUT_DIR]")

        module = launch_args[0]
        if not module.startswith('emwrap.'):
            raise Exception(
                f"Invalid emwrap module: {module}. "
                "Expected a Python module path such as 'emwrap.warp.warp_mctf'.")

        old_argv = sys.argv
        try:
            sys.argv = [module, *launch_args[1:]]
            runpy.run_module(module, run_name='__main__', alter_sys=True)
        except SystemExit as exc:
            code = exc.code if exc.code is not None else 0
            sys.exit(code)
        finally:
            sys.argv = old_argv

        sys.exit(0)

    @classmethod
    def _submit(cls, submit_args):
        """Submit a job by delegating to emw --submit.

        Usage: emh --submit JOB_TYPE PARAMS_OR_FILE OUTPUT_FOLDER
               [--path PROJECT] [--dry]
        """
        from emwrap.base.project_manager import ProjectManager

        old_argv = sys.argv
        try:
            sys.argv = ['emw', '--submit', *submit_args]
            ProjectManager.main()
        finally:
            sys.argv = old_argv

    @classmethod
    def _run_server(cls, port=None):
        """ Run the emh instance at INSTANCE_DIR
        (~/.emhub/instances/tomo). If the instance does not exist yet, it
        is first created as a minimal emhub instance (via
        'emh-data --create_minimal') and the processing 'extra' files
        shipped with emhub are copied into it.

        Flask is launched directly with the current Python interpreter
        (sys.executable -m flask), instead of the instance 'run.sh' script,
        so the server always runs in the same environment as 'emh'
        and nothing in the instance folder can override it (e.g. by
        sourcing another environment).

        The server is started on PORT when given, otherwise on a free port
        chosen automatically (see _find_free_port()), announced with a
        visible banner so the port can be used to set up an ssh tunnel if
        needed. The RUN_LOGGED_USER (admin) is automatically logged in for
        every request, via emhub's EMHUB_LOGGED_USER environment variable,
        so no login step is needed for this local/HPC use case.
        """
        if not os.path.exists(INSTANCE_DIR):
            print(f">>> Instance not found, creating a minimal instance at: "
                  f"{Color.bold(INSTANCE_DIR)}")
            subprocess.run([sys.executable, '-m', 'emhub.data',
                            '--create_minimal', INSTANCE_DIR], check=True)
            cls._copy_processing_extras(INSTANCE_DIR)
        else:
            print(f">>> Using existing instance at: {Color.bold(INSTANCE_DIR)}")

        port = cls._resolve_port(port)
        cls._print_port_banner(port)

        print(f">>> Running instance: {Color.bold(INSTANCE_DIR)}")
        print(f">>> Python: {Color.bold(sys.executable)}")
        env = os.environ.copy()
        env.update({
            'FLASK_APP': 'emhub',
            'EMHUB_INSTANCE': INSTANCE_DIR,
            'EMHUB_SERVER_URL': f'http://127.0.0.1:{port}',
            # Same client credentials the minimal instance 'bashrc' sets
            'EMHUB_USER': 'admin',
            'EMHUB_PASSWORD': 'admin',
            # Fall back to the tomography projects list unless the user
            # chose another default page.
            'EMHUB_DEFAULT_CONTENT': env.get('EMHUB_DEFAULT_CONTENT',
                                             'processing_tomo_list'),
            # emhub's '_login_user_from_env' before_request hook (see
            # emhub/emhub/__init__.py) logs this user in automatically on
            # every request when EMHUB_LOGGED_USER is set, so no login page
            # is shown for this local/HPC use case.
            'EMHUB_LOGGED_USER': RUN_LOGGED_USER,
        })
        cmd = [sys.executable, '-m', 'flask', 'run', '--debug',
               '--port', str(port)]
        sys.exit(subprocess.call(cmd, cwd=INSTANCE_DIR, env=env))

    @classmethod
    def main(cls):
        p = argparse.ArgumentParser(
            prog='emh',
            description='EMhub installer, launcher and configuration manager',
            epilog=("Job launcher: emh --launch MODULE [-i JOB.STAR] [-o OUT/]\n"
                    "Job submit:    emh --submit JOB_TYPE PARAMS OUTPUT_FOLDER"))

        g = p.add_mutually_exclusive_group()
        g.add_argument('--config', '-c', metavar='ACTION',
                       help="Manage the emwrap configuration. ACTION is one of: "
                            "'list' (print the current configuration, the "
                            "built-in layer merged with the site one), "
                            "'list:builtin' or 'list:site' (print one layer), "
                            "'check' (validate the current configuration), "
                            "'form:JOB_TYPE' (print the form for the given job "
                            "type), 'export:FILE' (write the inline JSON of "
                            "EMWRAP_CONFIG to a site config file), or "
                            "'test-queue:NAME[:GPUS][:submit]' (dry run of a "
                            "queue: the job script and submit command of a "
                            "test job; with 'submit', the test job is "
                            "submitted), 'queue-tests[:NAME]' or "
                            "'delete-queue-tests[:NAME]' (the test runs).")
        g.add_argument('--update', '-u', action='store_true',
                       help="Pull the latest changes (git pull --prune) for "
                            "the emtools/emhub/emwrap source checkouts, "
                            "then copy any missing configuration file "
                            "(emwrap.bashrc) into the installation folder "
                            "(the one holding this emh script) and "
                            "create its 'scripts' folder if missing, copying "
                            "into it any missing script template.")
        g.add_argument('--run', '-r', nargs='?', const=0, default=None,
                       type=int, metavar='PORT',
                       help=f"Run the emh instance at {INSTANCE_DIR}. "
                            "If it does not exist yet, it is created as a "
                            "minimal emhub instance and the processing extra "
                            "files shipped with emhub are copied into it. "
                            "Optional PORT; if omitted, an unused port is "
                            "chosen automatically.")
        g.add_argument('--test', '-t', metavar='TEST_NAME',
                       help="Proxy to execute emwrap.tests module for running tests.")

        a = sys.argv[1] if len(sys.argv) > 1 else ''

        # Bypass args parsing and run tests directly via emwrap.tests.main
        if a in ['--test', '-t']:
            from emwrap.tests.main import main
            main(sys.argv[2:])
            sys.exit(0)

        # Bypass args parsing and launch an emwrap job module directly
        if a in ['--launch', '-l']:
            cls._launch(sys.argv[2:])
            sys.exit(0)

        # Bypass args parsing and submit a job (Relion external jobs / emhub UI)
        if a == '--submit':
            cls._submit(sys.argv[2:])
            sys.exit(0)

        # Bypass args parsing and only set up the configuration files and
        # 'scripts' folder (internal, used by '--update' after pulling)
        if a == '--update-config':
            cls._update_config()
            sys.exit(0)

        args = p.parse_args()

        if args.run is not None:
            cls._run_server(port=args.run or None)
        elif args.update:
            cls._run_update()
        elif args.config is not None:
            cls._run_config(args.config)
        else:
            p.print_help(sys.stderr)
            sys.exit(1)


if __name__ == '__main__':
    EMhubTomo.main()
